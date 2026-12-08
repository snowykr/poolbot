package bot

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"poolbot/internal/models"
)

func inactiveActivityPersistenceFixture() (cleanupChannelTarget, models.Channel) {
	target := cleanupChannelTarget{GuildID: "guild-1", ID: "channel-1"}
	armed := time.Date(2026, time.March, 1, 0, 0, 0, 123456000, time.UTC)
	return target, models.Channel{
		GuildID: target.GuildID, ChannelID: target.ID, Enabled: true, Option: " Periodic ",
		Interval: 300, PolicyRevision: 2, LastActivity: &armed,
	}
}

func TestInactiveActivityPersistenceRearmsEqualCrossingAfterClear(t *testing.T) {
	ctx := t.Context()
	target, old := inactiveActivityPersistenceFixture()
	token := &inactiveActivityFinalization{expected: old, cleared: true, done: make(chan struct{})}
	close(token.done)
	cleared := old
	cleared.LastActivity = nil
	at := old.LastActivity.Add(700 * time.Nanosecond)
	var writes int
	committed := cleared
	committed.ConfigGeneration++
	committed.LastActivity = old.LastActivity

	result, row, err := persistInactiveActivity(ctx, target, at, token, &old,
		func(gotCtx context.Context, guildID, channelID string) (*models.Channel, error) {
			if gotCtx != ctx || guildID != target.GuildID || channelID != target.ID {
				t.Fatalf("read used wrong context or target: %v %s/%s", gotCtx, guildID, channelID)
			}
			return &cleared, nil
		},
		func(gotCtx context.Context, expected models.Channel, receipt time.Time, protect bool) (*models.Channel, error) {
			writes++
			if gotCtx != ctx || !reflect.DeepEqual(expected, cleared) || receipt != *old.LastActivity || protect {
				t.Fatalf("wrong CAS arguments: %v %+v %v protect=%t", gotCtx, expected, receipt, protect)
			}
			return &committed, nil
		},
	)
	if result != inactiveActivityPersistenceAdvanced || row != &committed || err != nil || writes != 1 {
		t.Fatalf("equal crossing did not rearm cleared policy: result=%v row=%+v err=%v writes=%d", result, row, err, writes)
	}
}

func TestInactiveActivityPersistenceProtectsOnlyExactAmbiguousArm(t *testing.T) {
	for _, tc := range []struct {
		name      string
		change    func(*models.Channel)
		scoped    bool
		clearMiss bool
		want      inactiveActivityPersistenceDisposition
	}{
		{name: "exact arm including held policy", change: func(row *models.Channel) {
			hold := row.LastActivity.Add(time.Minute)
			row.PermissionSuspendedAt = &hold
		}, want: inactiveActivityPersistenceAdvanced},
		{name: "definite clear miss with exact arm", clearMiss: true, want: inactiveActivityPersistenceCovered},
		{name: "replaced revision live receipt", change: func(row *models.Channel) { row.PolicyRevision++ }, want: inactiveActivityPersistenceCovered},
		{name: "replaced revision historical receipt", change: func(row *models.Channel) { row.PolicyRevision++ }, scoped: true, want: inactiveActivityPersistenceIneligible},
		{name: "replaced generation historical receipt", change: func(row *models.Channel) { row.ConfigGeneration++ }, scoped: true, want: inactiveActivityPersistenceIneligible},
		{name: "different arm same version", change: func(row *models.Channel) {
			arm := row.LastActivity.Add(time.Second)
			row.LastActivity = &arm
		}, want: inactiveActivityPersistenceCovered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target, old := inactiveActivityPersistenceFixture()
			token := &inactiveActivityFinalization{expected: old, done: make(chan struct{})}
			if !tc.clearMiss {
				token.err = errors.New("clear response lost")
			}
			close(token.done)
			live := old
			if tc.change != nil {
				tc.change(&live)
			}
			at := old.LastActivity.Add(-time.Second)
			var scope *models.Channel
			if tc.scoped {
				scope = &old
			}
			committed := live
			committed.ConfigGeneration++
			result, row, err := persistInactiveActivity(t.Context(), target, at, token, scope,
				func(context.Context, string, string) (*models.Channel, error) { return &live, nil },
				func(_ context.Context, expected models.Channel, receipt time.Time, protect bool) (*models.Channel, error) {
					if tc.want != inactiveActivityPersistenceAdvanced || !protect || !reflect.DeepEqual(expected, live) || !receipt.Equal(at) {
						t.Fatalf("unexpected protected CAS: %+v receipt=%v protect=%t", expected, receipt, protect)
					}
					return &committed, nil
				},
			)
			var wantRow *models.Channel
			switch tc.want {
			case inactiveActivityPersistenceAdvanced:
				wantRow = &committed
			case inactiveActivityPersistenceCovered:
				wantRow = &live
			}
			if result != tc.want || row != wantRow || err != nil {
				t.Fatalf("unexpected outcome: result=%v want=%v row=%+v wantRow=%+v err=%v", result, tc.want, row, wantRow, err)
			}
		})
	}
}

func TestInactiveActivityPersistenceDistinguishesMissAbsentAndAmbiguousWrite(t *testing.T) {
	ctx := t.Context()
	target, current := inactiveActivityPersistenceFixture()
	at := current.LastActivity.Add(time.Second)
	live := &current
	var writeErr error
	read := func(context.Context, string, string) (*models.Channel, error) { return live, nil }
	advance := func(context.Context, models.Channel, time.Time, bool) (*models.Channel, error) {
		if live == nil {
			t.Fatal("must not write an absent row")
		}
		return nil, writeErr
	}

	result, row, err := persistInactiveActivity(ctx, target, at, nil, nil, read, advance)
	if result != inactiveActivityPersistenceRetry || row != nil || err != nil {
		t.Fatalf("CAS miss did not request a fresh read: result=%v row=%+v err=%v", result, row, err)
	}
	writeErr = context.DeadlineExceeded
	result, row, err = persistInactiveActivity(ctx, target, at, nil, nil, read, advance)
	if result != inactiveActivityPersistenceFailed || row != nil || !errors.Is(err, writeErr) || err == writeErr {
		t.Fatalf("ambiguous write did not preserve the wrapped error: result=%v row=%+v err=%v", result, row, err)
	}
	live = nil
	result, row, err = persistInactiveActivity(ctx, target, at, nil, nil, read, advance)
	if result != inactiveActivityPersistenceIneligible || row != nil || err != nil {
		t.Fatalf("fresh absent row did not settle as ineligible: result=%v row=%+v err=%v", result, row, err)
	}
}

type inactiveActivityPersistenceWaitContext struct {
	context.Context
	waiting chan struct{}
}

func (c inactiveActivityPersistenceWaitContext) Done() <-chan struct{} {
	select {
	case c.waiting <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func TestInactiveActivityPersistenceCancelsWhileWaitingForClear(t *testing.T) {
	target, old := inactiveActivityPersistenceFixture()
	token := &inactiveActivityFinalization{expected: old, done: make(chan struct{})}
	defer close(token.done)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := make(chan struct{}, 1)
	type outcome struct {
		result inactiveActivityPersistenceDisposition
		row    *models.Channel
		err    error
	}
	finished := make(chan outcome, 1)
	go func() {
		result, row, err := persistInactiveActivity(inactiveActivityPersistenceWaitContext{ctx, waiting}, target, *old.LastActivity, token, nil,
			func(context.Context, string, string) (*models.Channel, error) {
				return nil, errors.New("unexpected policy read before finalization")
			}, nil,
		)
		finished <- outcome{result, row, err}
	}()
	select {
	case <-waiting:
	case got := <-finished:
		t.Fatalf("returned before waiting on the token: %+v", got)
	case <-time.After(time.Second):
		t.Fatal("never entered context-aware token wait")
	}
	cancel()
	select {
	case got := <-finished:
		if got.result != inactiveActivityPersistenceFailed || got.row != nil || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("unexpected cancellation outcome: %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not release token wait")
	}
}
