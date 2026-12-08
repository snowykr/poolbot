package bot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgocache "github.com/disgoorg/disgo/cache"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgorest "github.com/disgoorg/disgo/rest"

	"poolbot/internal/database"
	"poolbot/internal/models"
)

const testMusicNoticeMarker = "0123456789abcdef0123456789abcdef"
const testMusicNoticeMarkerLine = "||poolbot:music-notice:v1:" + testMusicNoticeMarker + "||"
const testMusicNoticeContent = "<@7002>\n" + testMusicNoticeMarkerLine

type musicNoticeTestTransport func(*http.Request) (*http.Response, error)

func (f musicNoticeTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func musicNoticeTestRuntime(roundTrip musicNoticeTestTransport, opts ...disgorest.ClientConfigOpt) *disgoRuntime {
	caches := disgocache.New()
	caches.SetSelfUser(disgodiscord.OAuth2User{User: disgodiscord.User{ID: 7001, Bot: true}})
	clientOpts := []disgorest.ClientConfigOpt{
		disgorest.WithURL("https://discord.invalid"),
		disgorest.WithHTTPClient(&http.Client{Transport: roundTrip}),
		disgorest.WithLogger(slog.New(slog.DiscardHandler)),
		disgorest.WithRateLimiter(disgorest.NewNoopRateLimiter()),
	}
	return &disgoRuntime{client: &disgobot.Client{
		Caches: caches,
		Rest:   disgorest.New(disgorest.NewClient("", append(clientOpts, opts...)...)),
	}}
}

func musicNoticeTestResponse(status int, body string) (*http.Response, error) {
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Body:       io.NopCloser(strings.NewReader(body)),
	}, nil
}

func musicNoticeTestMessage(id, channel, author, content string) string {
	return fmt.Sprintf(`{"id":%q,"channel_id":%q,"type":0,"author":{"id":%q,"bot":true},"content":%q}`, id, channel, author, content)
}

type lostNoticeResponseStore struct {
	recoveryTestStore
	intent *models.MusicNoticeIntent
}

func (s lostNoticeResponseStore) ArmMusicNoticeIntent(_ context.Context, guild, channel, bot, marker string, generation int64, topologyVersion database.CleanupTopologyVersion) (bool, error) {
	if topologyVersion != s.topologyVersion {
		return false, nil
	}
	*s.intent = models.MusicNoticeIntent{GuildID: guild, ChannelID: channel, BotUserID: bot, Marker: marker, ConfigGeneration: generation, Attempts: 1}
	return true, nil
}

func TestDisgoMarkedMusicNoticeAcceptedBeforeLossIsRecoveredAfterRestart(t *testing.T) {
	const guild, channel, requester = "5000", "6001", "7002"
	created := time.Date(2026, time.November, 22, 12, 0, 0, 0, time.UTC)
	id := snowflakeID(created)
	var intent models.MusicNoticeIntent
	store := lostNoticeResponseStore{
		recoveryTestStore: recoveryTestStore{t: t, guildID: guild, topologyVersion: database.CleanupTopologyVersion{Guild: 2}},
		intent:            &intent,
	}
	var acceptedContent string
	posts := 0
	initial := newTestBot()
	defer initial.Stop()
	initial.musicNoticeIntentStoreOverride = store
	initial.runtime = musicNoticeTestRuntime(func(request *http.Request) (*http.Response, error) {
		switch request.Method {
		case http.MethodGet:
			return musicNoticeTestResponse(http.StatusOK, `[ {"id":"105","channel_id":"6001","type":0,"author":{"id":"7002"}} ]`)
		case http.MethodPost:
			posts++
			var body struct {
				Content string               `json:"content"`
				Embeds  []disgodiscord.Embed `json:"embeds"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			wantContent := "<@" + requester + ">\n||poolbot:music-notice:v1:" + intent.Marker + "||"
			if intent.Marker == "" || intent.ChannelID != channel || intent.BotUserID != "7001" || body.Content != wantContent || len(body.Embeds) != 1 {
				t.Fatal("outgoing notice did not carry its durably scoped marker in content")
			}
			acceptedContent = body.Content
			settleMusicNoticeTestTopology(t, initial, guild, true)
			return nil, syscall.ECONNRESET
		default:
			t.Fatalf("unexpected initial method %s", request.Method)
			return nil, nil
		}
	})
	spec := newCommandEmbedMessageSpec("오류", "음악 재생에 실패했습니다.", musicCommandErrorColor, false)
	if err := initial.sendDurableMusicPanelFailureNotice(t.Context(), guild, channel, requester, 2, spec); err != errMusicNoticeDiscordRequest || posts != 1 || acceptedContent == "" || intent.Marker == "" {
		t.Fatalf("lost-response result: err=%v posts=%d accepted=%v armed=%v", err, posts, acceptedContent != "", intent.Marker != "")
	}
	initial.Stop()

	intent.LeaseToken = "first-recovery-token"
	store.topologyVersion = database.CleanupTopologyVersion{Guild: 3}
	var claims, reads int
	store.claim = func(context.Context) (*models.MusicNoticeIntent, error) {
		claims++
		return &intent, nil
	}
	var promotedID string
	store.promote = func(_ context.Context, marker, token, messageID string, noticedAt, expiresAt time.Time) (bool, error) {
		if claims != 2 || marker != intent.Marker || token != "fresh-recovery-token" || messageID != id || !noticedAt.Equal(created) || !expiresAt.Equal(created.Add(time.Minute)) {
			t.Fatalf("recovered wrong notice or TTL: %s %v %v", messageID, noticedAt, expiresAt)
		}
		promotedID = messageID
		return true, nil
	}
	restarted := newTestBot()
	defer restarted.Stop()
	restarted.musicNoticeIntentStoreOverride = &store
	restarted.runtime = musicNoticeTestRuntime(func(request *http.Request) (*http.Response, error) {
		reads++
		if request.Method != http.MethodGet || request.URL.Path != "/channels/"+channel+"/messages" {
			t.Fatalf("restart must only look up original channel, got %s %s", request.Method, request.URL.Path)
		}
		if reads == 1 {
			// The authorized GET finished after leave publication, before either
			// the durable sweep or a new activation could settle.
			if !restarted.publishCleanupTopology(cleanupTopologyScope{guildID: guild}, true) {
				t.Fatal("failed to publish leave during recovery GET")
			}
		}
		// History omits the accepted notice's embed after moderator suppression.
		accepted := musicNoticeTestMessage(id, channel, "7001", acceptedContent)
		decoy := musicNoticeTestMessage(snowflakeID(created.Add(time.Second)), channel, "7009", acceptedContent)
		return musicNoticeTestResponse(http.StatusOK, "["+decoy+","+accepted+"]")
	})
	restarted.recoverMusicNoticePage(t.Context())
	scope := cleanupTopologyScope{guildID: guild}
	if !restarted.publishCleanupTopology(scope, false) {
		t.Fatal("failed to publish rejoin")
	}
	restarted.recoverMusicNoticePage(t.Context())
	if claims != 0 || reads != 0 {
		t.Fatalf("claims=%d reads=%d before settled activation, want none", claims, reads)
	}
	settleMusicNoticeTestReceipt(t, restarted, scope, false)
	restarted.recoverMusicNoticePage(t.Context())
	restarted.recoverMusicNoticePage(t.Context())
	if claims != 1 || reads != 1 || promotedID != "" {
		t.Fatalf("stale reconciliation: claims=%d reads=%d promotion=%q, want one claim and read with no promotion", claims, reads, promotedID)
	}

	settleMusicNoticeTestReceipt(t, restarted, scope, true)
	settleMusicNoticeTestTopology(t, restarted, guild, false)
	intent.LeaseToken = "fresh-recovery-token"
	store.topologyVersion = database.CleanupTopologyVersion{Guild: 4}
	restarted.recoverMusicNoticePage(t.Context())
	if promotedID != id || posts != 1 || claims != 2 || reads != 2 {
		t.Fatalf("post-rejoin expiry ID=%q posts=%d claims=%d reads=%d, want exact accepted notice, two GETs and only the original send", promotedID, posts, claims, reads)
	}
}

func TestDisgoMarkedMusicNoticeDeleteStopsWithOwnerContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	runtime := musicNoticeTestRuntime(func(request *http.Request) (*http.Response, error) {
		calls++
		if request.Method != http.MethodDelete || request.URL.Path != "/channels/6001/messages/8003" {
			t.Fatalf("unexpected delete request: %s %s", request.Method, request.URL.Path)
		}
		if deadline, ok := request.Context().Deadline(); !ok || time.Until(deadline) > musicNoticeRESTTimeout {
			t.Fatal("notice delete has no bounded request deadline")
		}
		cancel()
		return nil, request.Context().Err()
	})
	b := newTestBot()
	defer b.Stop()
	b.runtime = runtime
	lease := "notice-lease"
	target := newClaimedMessageExpiryTarget(&models.MessageExpiry{ID: 1, GuildID: "5001", ChannelID: "6001", MessageID: "8003", Source: models.MessageExpirySourceMusicURLNotice, LeaseToken: &lease})
	if err := b.deleteClaimedMusicNotice(ctx, target); !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("cancel returned %v after %d calls", err, calls)
	}
}

func TestDisgoMarkedMusicNoticeRoundTripsRequesterOnlyWireBody(t *testing.T) {
	const (
		channel     = "6001"
		requester   = "7002"
		id          = "8003"
		title       = "오류"
		description = "음악 재생에 실패했습니다."
		color       = 0xc0392b
	)
	spec := newCommandEmbedMessageSpec(title, description, color, true)
	var accepted string
	var calls []string
	r := musicNoticeTestRuntime(func(r *http.Request) (*http.Response, error) {
		calls = append(calls, r.Method)
		if r.URL.Path != "/channels/"+channel+"/messages" {
			t.Fatalf("unexpected REST route %s", r.URL.Path)
		}
		switch r.Method {
		case http.MethodPost:
			var payload struct {
				Content         string          `json:"content"`
				Embeds          json.RawMessage `json:"embeds"`
				Flags           json.RawMessage `json:"flags"`
				AllowedMentions json.RawMessage `json:"allowed_mentions"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Fatal(err)
			}
			if payload.Content != testMusicNoticeContent || len(payload.Flags) != 0 {
				t.Fatalf("unexpected public content or flags: %+v", payload)
			}
			var mentions map[string]any
			if err := json.Unmarshal(payload.AllowedMentions, &mentions); err != nil {
				t.Fatal(err)
			}
			wantMentions := map[string]any{"parse": []any{}, "roles": []any{}, "users": []any{requester}, "replied_user": false}
			if !reflect.DeepEqual(mentions, wantMentions) {
				t.Fatalf("allowed_mentions = %#v, want %#v", mentions, wantMentions)
			}
			var embeds []disgodiscord.Embed
			if err := json.Unmarshal(payload.Embeds, &embeds); err != nil {
				t.Fatal(err)
			}
			if len(embeds) != 1 || embeds[0].Title != title || embeds[0].Description != description || embeds[0].Color != color || embeds[0].Footer != nil {
				t.Fatalf("existing embed was not preserved without a correlation footer: %+v", embeds)
			}
			accepted = fmt.Sprintf(`{"id":%q,"channel_id":%q,"type":0,"author":{"id":"7001","bot":true},"content":%q,"embeds":%s}`, id, channel, payload.Content, payload.Embeds)
			return musicNoticeTestResponse(http.StatusOK, accepted)
		case http.MethodGet:
			return musicNoticeTestResponse(http.StatusOK, "["+accepted+"]")
		default:
			t.Fatalf("unexpected REST method %s", r.Method)
			return nil, nil
		}
	})
	messageID, err := r.CreateMarkedMusicNotice(context.Background(), channel, requester, spec, testMusicNoticeMarker, func() bool { return true })
	if err != nil || messageID != id {
		t.Fatalf("create returned %q, %v", messageID, err)
	}
	matched, next, err := r.ReadMarkedMusicNoticePage(context.Background(), channel, "7001", testMusicNoticeMarker, "", func() bool { return true })
	if err != nil || matched != id || next != "" || !reflect.DeepEqual(calls, []string{http.MethodPost, http.MethodGet}) {
		t.Fatalf("history returned (%q, %q, %v) after requests %v", matched, next, err, calls)
	}
}

func TestDisgoMarkedMusicNoticeHistoryRejectsFalseMatches(t *testing.T) {
	const channel, author = "6001", "7001"
	valid := musicNoticeTestMessage("104", channel, author, testMusicNoticeContent)
	for _, tc := range []struct {
		name string
		row  string
	}{
		{"wrong author", musicNoticeTestMessage("104", channel, "7009", testMusicNoticeContent)},
		{"wrong channel", musicNoticeTestMessage("104", "6002", author, testMusicNoticeContent)},
		{"missing author", strings.Replace(valid, `,"author":{"id":"7001","bot":true}`, "", 1)},
		{"missing author ID", strings.Replace(valid, `"id":"7001",`, "", 1)},
		{"author not a bot", strings.Replace(valid, `"bot":true`, `"bot":false`, 1)},
		{"webhook", strings.Replace(valid, `"type":0`, `"type":0,"webhook_id":"7001"`, 1)},
		{"malformed webhook ID", strings.Replace(valid, `"type":0`, `"type":0,"webhook_id":null`, 1)},
		{"non-default message type", strings.Replace(valid, `"type":0`, `"type":19`, 1)},
		{"missing type", strings.Replace(valid, `,"type":0`, "", 1)},
		{"invalid ID", strings.Replace(valid, `"104"`, `"0"`, 1)},
		{"noncanonical ID", strings.Replace(valid, `"104"`, `"0104"`, 1)},
		{"malformed author", strings.Replace(valid, `"7001"`, `7001`, 1)},
		{"conflicting author IDs", strings.Replace(valid, `"id":"7001"`, `"id":"7009","id":"7001"`, 1)},
		{"alternate author key casing", strings.Replace(valid, `"id":"7001"`, `"ID":"7001"`, 1)},
		{"conflicting content", strings.Replace(valid, `"content":`, `"content":"unrelated","content":`, 1)},
		{"case-folded conflicting content", strings.Replace(valid, `"content":`, `"content":"unrelated","Content":`, 1)},
		{"non-string content", strings.Replace(valid, fmt.Sprintf(`"content":%q`, testMusicNoticeContent), `"content":123`, 1)},
		{"marker only in legacy footer", strings.TrimSuffix(musicNoticeTestMessage("104", channel, author, "<@7002>"), "}") + fmt.Sprintf(`,"embeds":[{"footer":{"text":%q}}]}`, "poolbot:music-notice:v1:"+testMusicNoticeMarker)},
		{"marker without requester", musicNoticeTestMessage("104", channel, author, testMusicNoticeMarkerLine)},
		{"marker without namespace", musicNoticeTestMessage("104", channel, author, "<@7002>\n||"+testMusicNoticeMarker+"||")},
		{"marker without spoiler", musicNoticeTestMessage("104", channel, author, "<@7002>\npoolbot:music-notice:v1:"+testMusicNoticeMarker)},
		{"wrong marker", musicNoticeTestMessage("104", channel, author, "<@7002>\n||poolbot:music-notice:v1:1123456789abcdef0123456789abcdef||")},
		{"marker with suffix on same line", musicNoticeTestMessage("104", channel, author, testMusicNoticeContent+"x")},
		{"marker with prefix on same line", musicNoticeTestMessage("104", channel, author, "<@7002>\nx"+testMusicNoticeMarkerLine)},
		{"extra trailing line", musicNoticeTestMessage("104", channel, author, testMusicNoticeContent+"\nextra")},
		{"extra leading line", musicNoticeTestMessage("104", channel, author, "extra\n"+testMusicNoticeContent)},
		{"extra blank line", musicNoticeTestMessage("104", channel, author, testMusicNoticeContent+"\n")},
		{"extra mention", musicNoticeTestMessage("104", channel, author, "<@7002> <@7003>\n"+testMusicNoticeMarkerLine)},
		{"role mention", musicNoticeTestMessage("104", channel, author, "<@&7002>\n"+testMusicNoticeMarkerLine)},
		{"mention with nickname syntax", musicNoticeTestMessage("104", channel, author, "<@!7002>\n"+testMusicNoticeMarkerLine)},
		{"noncanonical requester ID", musicNoticeTestMessage("104", channel, author, "<@07002>\n"+testMusicNoticeMarkerLine)},
		{"zero requester ID", musicNoticeTestMessage("104", channel, author, "<@0>\n"+testMusicNoticeMarkerLine)},
		{"out-of-range requester ID", musicNoticeTestMessage("104", channel, author, "<@18446744073709551616>\n"+testMusicNoticeMarkerLine)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			older := musicNoticeTestMessage("103", channel, author, "unrelated")
			r := musicNoticeTestRuntime(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodGet {
					t.Fatalf("recovery must be read-only, got %s", r.Method)
				}
				return musicNoticeTestResponse(http.StatusOK, "["+tc.row+","+older+"]")
			})
			matched, next, err := r.ReadMarkedMusicNoticePage(context.Background(), channel, author, testMusicNoticeMarker, "", func() bool { return true })
			if err != nil || matched != "" || next != "103" {
				t.Fatalf("history returned (%q, %q, %v)", matched, next, err)
			}
		})
	}

	for _, secondID := range []string{"104", "103"} {
		r := musicNoticeTestRuntime(func(*http.Request) (*http.Response, error) {
			second := musicNoticeTestMessage(secondID, channel, author, testMusicNoticeContent)
			return musicNoticeTestResponse(http.StatusOK, "["+valid+","+second+"]")
		})
		matched, next, err := r.ReadMarkedMusicNoticePage(context.Background(), channel, author, testMusicNoticeMarker, "", func() bool { return true })
		if !errors.Is(err, errMusicNoticeDiscordResponse) || matched != "" || next != "" {
			t.Fatalf("ambiguous matching page returned (%q, %q, %v)", matched, next, err)
		}
	}
}

func TestDisgoMarkedMusicNoticeHistoryUsesExactSnowflakeCursor(t *testing.T) {
	const channel, author = "6001", "7001"
	// All these snowflakes share the same timestamp, but the snowflake IDs differ.
	pages := []struct {
		before string
		body   string
		match  string
		next   string
	}{
		{"", "[" + strings.Join([]string{
			musicNoticeTestMessage("105", channel, author, "new"),
			musicNoticeTestMessage("103", channel, author, "oldest legitimate"),
			musicNoticeTestMessage("104", channel, author, "middle"),
			musicNoticeTestMessage("1", "6002", author, testMusicNoticeContent),
		}, ",") + "]", "", "103"},
		{"103", "[" + strings.Join([]string{
			musicNoticeTestMessage("103", channel, author, testMusicNoticeContent),
			musicNoticeTestMessage("102", channel, author, "older"),
		}, ",") + "]", "", "102"},
		{"102", "[]", "", ""},
		{"", "[" + musicNoticeTestMessage("106", channel, author, testMusicNoticeContent) + "]", "106", ""},
	}
	for _, page := range pages {
		r := musicNoticeTestRuntime(func(r *http.Request) (*http.Response, error) {
			q := r.URL.Query()
			if r.Method != http.MethodGet || q.Get("before") != page.before || q.Has("before") != (page.before != "") || q.Get("limit") != fmt.Sprint(musicNoticeHistoryLimit) || q.Has("after") {
				t.Fatalf("invalid page request %s %s", r.Method, r.URL.RawQuery)
			}
			return musicNoticeTestResponse(http.StatusOK, page.body)
		})
		matched, next, err := r.ReadMarkedMusicNoticePage(context.Background(), channel, author, testMusicNoticeMarker, page.before, func() bool { return true })
		if err != nil || matched != page.match || next != page.next {
			t.Fatalf("before %q: history returned (%q, %q, %v), want (%q, %q, nil)", page.before, matched, next, err, page.match, page.next)
		}
	}
}

func TestDisgoMarkedMusicNoticePreflightDenialAndCancellation(t *testing.T) {
	const channel = "6001"
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"readable", http.StatusOK, `[ {"id":"105","channel_id":"6001","type":0,"author":{"id":"7002"}} ]`, nil},
		{"empty not proof", http.StatusOK, `[]`, errMusicNoticeDiscordHistory},
		{"denied", http.StatusForbidden, `{"code":50013,"message":"raw body https://private.example/credential"}`, &disgorest.Error{Code: disgorest.JSONErrorCode(discordErrCodeMissingPermissions)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := musicNoticeTestRuntime(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodGet || r.URL.Query().Get("limit") != "1" {
					t.Fatalf("invalid preflight %s %s", r.Method, r.URL.RawQuery)
				}
				return musicNoticeTestResponse(tc.status, tc.body)
			})
			err := r.VerifyMusicNoticeHistory(context.Background(), channel, func() bool { return true })
			if !errors.Is(err, tc.want) {
				t.Fatalf("preflight error = %v, want %v", err, tc.want)
			}
			if tc.status == http.StatusForbidden {
				var restErr *disgorest.Error
				if !errors.As(err, &restErr) || restErr.Response.StatusCode != http.StatusForbidden || restErr.Code != disgorest.JSONErrorCode(discordErrCodeMissingPermissions) || restErr.Request != nil || len(restErr.RsBody) != 0 || strings.Contains(err.Error(), "private.example") {
					t.Fatalf("denial must be typed and sanitized: %v", err)
				}
			}
		})
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	requests := 0
	r := musicNoticeTestRuntime(func(r *http.Request) (*http.Response, error) {
		if _, ok := r.Context().Deadline(); !ok {
			t.Fatal("history request did not have a deadline")
		}
		requests++
		cancel()
		if !errors.Is(r.Context().Err(), context.Canceled) {
			t.Fatalf("request context did not inherit cancellation: %v", r.Context().Err())
		}
		return nil, fmt.Errorf("raw transport text: %w", r.Context().Err())
	})
	_, _, err := r.ReadMarkedMusicNoticePage(ctx, channel, "7001", testMusicNoticeMarker, "", func() bool { return true })
	if err != context.Canceled || requests != 1 {
		t.Fatalf("canceled history: requests = %d, err = %v", requests, err)
	}
	if err := r.VerifyMusicNoticeHistory(ctx, channel, func() bool { return true }); err != context.Canceled || requests != 1 {
		t.Fatalf("pre-canceled preflight: requests = %d, err = %v", requests, err)
	}
}

type musicNoticeRetryTestLimiter struct {
	disgorest.RateLimiter
	wait func(context.Context, *disgorest.CompiledEndpoint) error
}

func (musicNoticeRetryTestLimiter) MaxRetries() int { return 2 }

func (l musicNoticeRetryTestLimiter) Wait(ctx context.Context, endpoint *disgorest.CompiledEndpoint) error {
	if l.wait != nil {
		return l.wait(ctx, endpoint)
	}
	return l.RateLimiter.Wait(ctx, endpoint)
}

func TestDisgoMarkedMusicNoticeChecksDispatchAfterRateWaitOnEveryAttempt(t *testing.T) {
	spec := newCommandEmbedMessageSpec("error", "safe description", 1, false)
	for _, tc := range []struct {
		name       string
		refuseWait int
		want       []string
	}{
		{name: "initial attempt", refuseWait: 1, want: []string{"wait", "check"}},
		{name: "429 retry", refuseWait: 2, want: []string{"wait", "check", "POST", "wait", "check"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			waits := 0
			r := musicNoticeTestRuntime(func(request *http.Request) (*http.Response, error) {
				calls = append(calls, request.Method)
				return musicNoticeTestResponse(http.StatusTooManyRequests, `{"code":0,"message":"raw secret response"}`)
			}, disgorest.WithRateLimiter(musicNoticeRetryTestLimiter{
				RateLimiter: disgorest.NewNoopRateLimiter(),
				wait: func(context.Context, *disgorest.CompiledEndpoint) error {
					calls = append(calls, "wait")
					waits++
					return nil
				},
			}))
			id, err := r.CreateMarkedMusicNotice(t.Context(), "6001", "7002", spec, testMusicNoticeMarker, func() bool {
				calls = append(calls, "check")
				return waits < tc.refuseWait
			})
			if id != "" || err != errMusicNoticeDiscordDispatchRefused || !reflect.DeepEqual(calls, tc.want) {
				t.Fatalf("create returned (%q, %v) after %v, want dispatch refusal after %v", id, err, calls, tc.want)
			}
		})
	}
}

func TestDisgoMusicNoticeHistoryChecksTopologyAfterRateWait(t *testing.T) {
	const guild, channel, botUser, requester = "5000", "6001", "7001", "7002"
	for _, tc := range []struct {
		name     string
		recovery bool
		closeAt  int
	}{
		{name: "preflight", closeAt: 1},
		{name: "preflight retry", closeAt: 2},
		{name: "recovery", recovery: true, closeAt: 1},
		{name: "recovery retry", recovery: true, closeAt: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newTestBot()
			t.Cleanup(b.Stop)
			settleMusicNoticeTestTopology(t, b, guild, false)
			intent := models.MusicNoticeIntent{GuildID: guild, ChannelID: channel, BotUserID: botUser, Marker: testMusicNoticeMarker, LeaseToken: "lease"}
			var claims, waits, requests int
			b.musicNoticeIntentStoreOverride = recoveryTestStore{
				t: t, guildID: guild, topologyVersion: database.CleanupTopologyVersion{Guild: 2},
				claim: func(context.Context) (*models.MusicNoticeIntent, error) {
					claims++
					return &intent, nil
				},
			}
			b.runtime = musicNoticeTestRuntime(func(request *http.Request) (*http.Response, error) {
				requests++
				if request.Method != http.MethodGet || waits >= tc.closeAt {
					t.Fatalf("stale dispatch: method=%s waits=%d", request.Method, waits)
				}
				return musicNoticeTestResponse(http.StatusTooManyRequests, `{"code":0,"message":"raw secret response"}`)
			}, disgorest.WithRateLimiter(musicNoticeRetryTestLimiter{
				RateLimiter: disgorest.NewNoopRateLimiter(),
				wait: func(context.Context, *disgorest.CompiledEndpoint) error {
					waits++
					if waits == tc.closeAt && !b.publishCleanupTopology(cleanupTopologyScope{guildID: guild}, true) {
						t.Fatal("failed to publish leave during rate wait")
					}
					return nil
				},
			}))
			wantClaims := 0
			if tc.recovery {
				wantClaims = 1
				logs := captureBotLogsAtLevel(t, "warn", func() {
					if delay := b.recoverMusicNoticePage(t.Context()); delay != musicNoticeRecoveryIdlePoll {
						t.Errorf("poll delay = %v, want idle poll for local veto", delay)
					}
				})
				if strings.Contains(logs, "music_notice_recovery") {
					t.Errorf("local veto was logged as a recovery failure: %s", logs)
				}
			} else {
				spec := newCommandEmbedMessageSpec("error", "safe description", 1, false)
				if err := b.sendDurableMusicPanelFailureNotice(t.Context(), guild, channel, requester, 1, spec); err != errMusicNoticeDiscordDispatchRefused {
					t.Errorf("send returned %v, want preflight dispatch refusal", err)
				}
			}
			if claims != wantClaims || waits != tc.closeAt || requests != tc.closeAt-1 {
				t.Errorf("claims=%d waits=%d requests=%d, want %d/%d/%d", claims, waits, requests, wantClaims, tc.closeAt, tc.closeAt-1)
			}
		})
	}
}

func TestDisgoMusicNoticeHistoryRequiresDispatchCheckAndScrubsTransportErrors(t *testing.T) {
	const channel, botUser = "6001", "7001"
	requests := 0
	r := musicNoticeTestRuntime(func(request *http.Request) (*http.Response, error) {
		requests++
		if request.Method != http.MethodGet {
			t.Fatalf("unexpected history method %s", request.Method)
		}
		return nil, fmt.Errorf("raw secret transport: %w", disgodiscord.ErrCheckFailed)
	})
	if err := r.VerifyMusicNoticeHistory(t.Context(), channel, nil); err != errMusicNoticeDiscordInput {
		t.Errorf("unguarded preflight returned %v", err)
	}
	if _, _, err := r.ReadMarkedMusicNoticePage(t.Context(), channel, botUser, testMusicNoticeMarker, "", nil); err != errMusicNoticeDiscordInput {
		t.Errorf("unguarded recovery returned %v", err)
	}
	if requests != 0 {
		t.Fatalf("unguarded history reached transport %d times", requests)
	}
	allow := func() bool { return true }
	if err := r.VerifyMusicNoticeHistory(t.Context(), channel, allow); err != errMusicNoticeDiscordRequest {
		t.Errorf("preflight returned unsanitized or misclassified error: %v", err)
	}
	if _, _, err := r.ReadMarkedMusicNoticePage(t.Context(), channel, botUser, testMusicNoticeMarker, "", allow); err != errMusicNoticeDiscordRequest {
		t.Errorf("recovery returned unsanitized or misclassified error: %v", err)
	}
	if requests != 2 {
		t.Fatalf("guarded history reached transport %d times, want two", requests)
	}
}

func TestDisgoMarkedMusicNoticeCreateNeverRetriesUncertainSend(t *testing.T) {
	spec := newCommandEmbedMessageSpec("error", "safe description", 1, false)
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		transport error
		calls     int
		wantID    string
	}{
		{name: "definitive 429 rejection", status: http.StatusTooManyRequests, body: `{"code":0}`, calls: 2, wantID: "105"},
		{name: "uncertain 5xx", status: http.StatusBadGateway, body: `{"message":"raw secret response"}`, calls: 1},
		{name: "connection reset", transport: syscall.ECONNRESET, calls: 1},
		{name: "transport uses SDK check error", transport: disgodiscord.ErrCheckFailed, calls: 1},
		{name: "timeout", transport: context.DeadlineExceeded, calls: 1},
		{name: "missing response id", status: http.StatusOK, body: `{"channel_id":"6001"}`, calls: 1},
		{name: "wrong author in response", status: http.StatusOK, body: musicNoticeTestMessage("105", "6001", "7009", testMusicNoticeContent), calls: 1},
		{name: "wrong requester in response", status: http.StatusOK, body: musicNoticeTestMessage("105", "6001", "7001", "<@7003>\n"+testMusicNoticeMarkerLine), calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			r := musicNoticeTestRuntime(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodPost {
					t.Fatalf("unexpected method %s", r.Method)
				}
				calls++
				if calls > 1 {
					return musicNoticeTestResponse(http.StatusOK, musicNoticeTestMessage("105", "6001", "7001", testMusicNoticeContent))
				}
				if tc.transport != nil {
					return nil, fmt.Errorf("raw secret transport: %w", tc.transport)
				}
				return musicNoticeTestResponse(tc.status, tc.body)
			}, disgorest.WithRateLimiter(musicNoticeRetryTestLimiter{RateLimiter: disgorest.NewNoopRateLimiter()}))
			checks := 0
			id, err := r.CreateMarkedMusicNotice(context.Background(), "6001", "7002", spec, testMusicNoticeMarker, func() bool {
				checks++
				return true
			})
			if calls != tc.calls || checks != tc.calls || id != tc.wantID || (err == nil) != (tc.wantID != "") ||
				errors.Is(err, errMusicNoticeDiscordDispatchRefused) || strings.Contains(fmt.Sprint(err), "raw secret") || strings.Contains(fmt.Sprint(err), "discord.invalid") {
				t.Fatalf("create returned (%q, %v) after %d requests and %d checks", id, err, calls, checks)
			}
		})
	}
}

func TestDisgoMarkedMusicNoticeRejectsMarkerOrMentionInjectionWithoutREST(t *testing.T) {
	r := musicNoticeTestRuntime(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid request must not reach REST")
		return nil, nil
	})
	spec := newCommandEmbedMessageSpec("error", "safe description", 1, false)
	for _, tc := range []struct{ user, marker string }{
		{"7002> @everyone <@7003", testMusicNoticeMarker},
		{"7002", "0123456789abcdef0123456789abcde<"},
		{"7002", testMusicNoticeMarkerLine},
	} {
		if id, err := r.CreateMarkedMusicNotice(context.Background(), "6001", tc.user, spec, tc.marker, func() bool { return true }); id != "" || !errors.Is(err, errMusicNoticeDiscordInput) {
			t.Fatalf("unsafe input returned (%q, %v)", id, err)
		}
	}
	if id, err := r.CreateMarkedMusicNotice(context.Background(), "6001", "7002", spec, testMusicNoticeMarker, nil); id != "" || !errors.Is(err, errMusicNoticeDiscordInput) {
		t.Fatalf("unguarded request returned (%q, %v)", id, err)
	}
	r.client.Caches = disgocache.New()
	if id, err := r.CreateMarkedMusicNotice(context.Background(), "6001", "7002", spec, testMusicNoticeMarker, func() bool { return true }); id != "" || !errors.Is(err, errMusicNoticeDiscordUnavailable) {
		t.Fatalf("unestablished posting identity returned (%q, %v)", id, err)
	}
}
