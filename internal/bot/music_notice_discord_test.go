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

func (s lostNoticeResponseStore) ArmMusicNoticeIntent(_ context.Context, guild, channel, bot, marker string, generation int64) (bool, error) {
	*s.intent = models.MusicNoticeIntent{GuildID: guild, ChannelID: channel, BotUserID: bot, Marker: marker, ConfigGeneration: generation, Attempts: 1}
	return true, nil
}

func TestDisgoMarkedMusicNoticeAcceptedBeforeLossIsRecoveredAfterRestart(t *testing.T) {
	const guild, channel, requester = "5000", "6001", "7002"
	created := time.Date(2026, time.November, 22, 12, 0, 0, 0, time.UTC)
	id := snowflakeID(created)
	var intent models.MusicNoticeIntent
	store := lostNoticeResponseStore{intent: &intent, recoveryTestStore: recoveryTestStore{t: t}}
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
			return nil, syscall.ECONNRESET
		default:
			t.Fatalf("unexpected initial method %s", request.Method)
			return nil, nil
		}
	})
	spec := newCommandEmbedMessageSpec("오류", "음악 재생에 실패했습니다.", musicCommandErrorColor, false)
	if err := initial.sendDurableMusicPanelFailureNotice(t.Context(), guild, channel, requester, 2, spec); err == nil || posts != 1 || acceptedContent == "" || intent.Marker == "" {
		t.Fatalf("lost-response result: err=%v posts=%d accepted=%v armed=%v", err, posts, acceptedContent != "", intent.Marker != "")
	}
	initial.Stop()

	intent.LeaseToken = "recovery-token"
	store.claim = func(context.Context) (*models.MusicNoticeIntent, error) { return &intent, nil }
	var promotedID string
	store.promote = func(_ context.Context, marker, token, messageID string, noticedAt, expiresAt time.Time) (bool, error) {
		if marker != intent.Marker || token != intent.LeaseToken || messageID != id || !noticedAt.Equal(created) || !expiresAt.Equal(created.Add(time.Minute)) {
			t.Fatalf("recovered wrong notice or TTL: %s %v %v", messageID, noticedAt, expiresAt)
		}
		promotedID = messageID
		return true, nil
	}
	restarted := newTestBot()
	defer restarted.Stop()
	restarted.musicNoticeIntentStoreOverride = store
	restarted.runtime = musicNoticeTestRuntime(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodGet || request.URL.Path != "/channels/"+channel+"/messages" {
			t.Fatalf("restart must only look up original channel, got %s %s", request.Method, request.URL.Path)
		}
		// History omits the accepted notice's embed after moderator suppression.
		accepted := musicNoticeTestMessage(id, channel, "7001", acceptedContent)
		decoy := musicNoticeTestMessage(snowflakeID(created.Add(time.Second)), channel, "7009", acceptedContent)
		return musicNoticeTestResponse(http.StatusOK, "["+decoy+","+accepted+"]")
	})
	restarted.recoverMusicNoticePage(t.Context())
	if promotedID != id || posts != 1 {
		t.Fatalf("post-restart expiry ID=%q posts=%d, want exact accepted notice and only the original send", promotedID, posts)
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
	if err := runtime.DeleteMusicNotice(ctx, "6001", "8003"); !errors.Is(err, context.Canceled) || calls != 1 {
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
	messageID, err := r.CreateMarkedMusicNotice(context.Background(), channel, requester, spec, testMusicNoticeMarker)
	if err != nil || messageID != id {
		t.Fatalf("create returned %q, %v", messageID, err)
	}
	matched, next, err := r.ReadMarkedMusicNoticePage(context.Background(), channel, "7001", testMusicNoticeMarker, "")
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
			matched, next, err := r.ReadMarkedMusicNoticePage(context.Background(), channel, author, testMusicNoticeMarker, "")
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
		matched, next, err := r.ReadMarkedMusicNoticePage(context.Background(), channel, author, testMusicNoticeMarker, "")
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
		matched, next, err := r.ReadMarkedMusicNoticePage(context.Background(), channel, author, testMusicNoticeMarker, page.before)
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
			err := r.VerifyMusicNoticeHistory(context.Background(), channel)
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
	_, _, err := r.ReadMarkedMusicNoticePage(ctx, channel, "7001", testMusicNoticeMarker, "")
	if err != context.Canceled || requests != 1 {
		t.Fatalf("canceled history: requests = %d, err = %v", requests, err)
	}
	if err := r.VerifyMusicNoticeHistory(ctx, channel); err != context.Canceled || requests != 1 {
		t.Fatalf("pre-canceled preflight: requests = %d, err = %v", requests, err)
	}
}

type musicNoticeRetryTestLimiter struct{ disgorest.RateLimiter }

func (musicNoticeRetryTestLimiter) MaxRetries() int { return 2 }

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
			}, disgorest.WithRateLimiter(musicNoticeRetryTestLimiter{disgorest.NewNoopRateLimiter()}))
			id, err := r.CreateMarkedMusicNotice(context.Background(), "6001", "7002", spec, testMusicNoticeMarker)
			if calls != tc.calls || id != tc.wantID || (err == nil) != (tc.wantID != "") || strings.Contains(fmt.Sprint(err), "raw secret") || strings.Contains(fmt.Sprint(err), "discord.invalid") {
				t.Fatalf("create returned (%q, %v) after %d requests", id, err, calls)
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
		if id, err := r.CreateMarkedMusicNotice(context.Background(), "6001", tc.user, spec, tc.marker); id != "" || !errors.Is(err, errMusicNoticeDiscordInput) {
			t.Fatalf("unsafe input returned (%q, %v)", id, err)
		}
	}
	r.client.Caches = disgocache.New()
	if id, err := r.CreateMarkedMusicNotice(context.Background(), "6001", "7002", spec, testMusicNoticeMarker); id != "" || !errors.Is(err, errMusicNoticeDiscordUnavailable) {
		t.Fatalf("unestablished posting identity returned (%q, %v)", id, err)
	}
}
