package bot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgorest "github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"
)

// discordMusicNoticeRuntime is limited to the panel's durable public fallback.
// The caller must record the owned runtime's authenticated bot ID before creating a notice.
// Every request requires allowDispatch, checked after the SDK rate limiter on each attempt.
type discordMusicNoticeRuntime interface {
	MusicNoticeBotUserID() string
	VerifyMusicNoticeHistory(ctx context.Context, channelID string, allowDispatch func() bool) error
	CreateMarkedMusicNotice(ctx context.Context, channelID, userID string, spec commandMessageSpec, marker string, allowDispatch func() bool) (messageID string, err error)
	ReadMarkedMusicNoticePage(ctx context.Context, channelID, botUserID, marker, before string, allowDispatch func() bool) (matchedID, nextBefore string, err error)
}

var _ discordMusicNoticeRuntime = (*disgoRuntime)(nil)

const (
	musicNoticeMarkerPrefix = "poolbot:music-notice:v1:"
	musicNoticeHistoryLimit = 50
	musicNoticeRESTTimeout  = 10 * time.Second
)

var (
	errMusicNoticeDiscordUnavailable     = errors.New("music notice Discord runtime unavailable")
	errMusicNoticeDiscordInput           = errors.New("invalid music notice Discord input")
	errMusicNoticeDiscordResponse        = errors.New("unverified music notice Discord response")
	errMusicNoticeDiscordHistory         = errors.New("music notice history not verified")
	errMusicNoticeDiscordRequest         = errors.New("music notice Discord request failed")
	errMusicNoticeDiscordDispatchRefused = errors.New("music notice Discord dispatch refused")
)

// Decode only correlation fields and keep absence of type distinct from a default message.
// History may omit guild_id; the Discord channel ID globally identifies the guild channel.
type musicNoticeDiscordMessage struct {
	ID        string                    `json:"id"`
	ChannelID string                    `json:"channel_id"`
	Content   string                    `json:"content"`
	Type      *disgodiscord.MessageType `json:"type"`
	WebhookID json.RawMessage           `json:"webhook_id"`
	Author    struct {
		ID  string `json:"id"`
		Bot bool   `json:"bot"`
	} `json:"author"`
}

func (r *disgoRuntime) MusicNoticeBotUserID() string {
	if r == nil || r.client == nil || r.client.Caches == nil {
		return ""
	}
	self, ok := r.client.Caches.SelfUser()
	if !ok || self.ID == 0 || !self.Bot {
		return ""
	}
	return self.ID.String()
}

func (r *disgoRuntime) CreateMarkedMusicNotice(ctx context.Context, channelID, userID string, spec commandMessageSpec, marker string, allowDispatch func() bool) (string, error) {
	channel, requester := musicNoticeDiscordID(channelID), musicNoticeDiscordID(userID)
	markerLine := musicNoticeDiscordMarkerLine(marker)
	if channel == 0 || requester == 0 || markerLine == "" || len(spec.Embeds) != 1 || allowDispatch == nil {
		return "", errMusicNoticeDiscordInput
	}
	botUserID := r.MusicNoticeBotUserID()
	if botUserID == "" {
		return "", errMusicNoticeDiscordUnavailable
	}

	// A moderator can suppress embeds without changing the bot-owned content.
	body := disgodiscord.MessageCreate{
		Content: requesterMention(requester.String(), "") + "\n" + markerLine,
		Embeds:  spec.disgoEmbeds(),
		AllowedMentions: &disgodiscord.AllowedMentions{
			Parse: []disgodiscord.AllowedMentionType{},
			Roles: []snowflake.ID{},
			Users: []snowflake.ID{requester},
		},
	}

	// Use the pinned SDK's endpoint and authenticated client (including its rate limiter).
	raw, err := r.doMusicNoticeDiscordRequest(ctx, disgorest.CreateMessage.Compile(nil, channel), body, allowDispatch)
	if err != nil {
		return "", err
	}
	message, id := decodeMusicNoticeDiscordMessage(raw, channelID)
	if id == 0 || !message.ownedBy(botUserID) || message.Content != body.Content {
		return "", errMusicNoticeDiscordResponse
	}
	return message.ID, nil
}

func (r *disgoRuntime) VerifyMusicNoticeHistory(ctx context.Context, channelID string, allowDispatch func() bool) error {
	channel := musicNoticeDiscordID(channelID)
	if channel == 0 || allowDispatch == nil {
		return errMusicNoticeDiscordInput
	}
	messages, err := r.readMusicNoticeDiscordMessages(ctx, channel, 0, 1, allowDispatch)
	if err != nil {
		return err
	}
	// Discord may return an empty result without Read Message History permission.
	// Require positive evidence that history is readable before allowing a send.
	if len(messages) != 1 {
		return errMusicNoticeDiscordHistory
	}
	if _, id := decodeMusicNoticeDiscordMessage(messages[0], channelID); id == 0 {
		return errMusicNoticeDiscordHistory
	}
	return nil
}

func (r *disgoRuntime) ReadMarkedMusicNoticePage(ctx context.Context, channelID, botUserID, marker, before string, allowDispatch func() bool) (string, string, error) {
	channel, cursor := musicNoticeDiscordID(channelID), musicNoticeDiscordID(before)
	markerLine := musicNoticeDiscordMarkerLine(marker)
	if channel == 0 || musicNoticeDiscordID(botUserID) == 0 || markerLine == "" || (before != "" && cursor == 0) || allowDispatch == nil {
		return "", "", errMusicNoticeDiscordInput
	}
	messages, err := r.readMusicNoticeDiscordMessages(ctx, channel, cursor, musicNoticeHistoryLimit, allowDispatch)
	if err != nil || len(messages) == 0 {
		return "", "", err
	}

	var oldest snowflake.ID
	var matchedID string
	seen := make(map[snowflake.ID]struct{}, len(messages))
	for _, raw := range messages {
		message, id := decodeMusicNoticeDiscordMessage(raw, channelID)
		if id == 0 || (cursor != 0 && id >= cursor) {
			continue
		}
		if _, duplicate := seen[id]; duplicate {
			return "", "", errMusicNoticeDiscordResponse
		}
		seen[id] = struct{}{}
		if oldest == 0 || id < oldest {
			oldest = id
		}
		if message.ownedBy(botUserID) && message.matchesMarkerLine(markerLine) {
			if matchedID != "" {
				return "", "", errMusicNoticeDiscordResponse
			}
			matchedID = message.ID
		}
	}
	if matchedID != "" {
		return matchedID, "", nil
	}
	if oldest == 0 {
		return "", "", errMusicNoticeDiscordResponse
	}
	// A short page is not proof of absence. Resume strictly below the oldest
	// validated snowflake, without imposing any ArmedAt timestamp floor.
	return "", oldest.String(), nil
}

func decodeMusicNoticeDiscordMessage(raw json.RawMessage, channelID string) (musicNoticeDiscordMessage, snowflake.ID) {
	var message musicNoticeDiscordMessage
	if json.Unmarshal(raw, &message) != nil || message.ChannelID != channelID {
		return message, 0
	}
	id := musicNoticeDiscordID(message.ID)
	if id == 0 {
		return message, 0
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if !uniqueMusicNoticeJSONValue(decoder, musicNoticeJSONFields{
		"id": nil, "channel_id": nil, "content": nil, "type": nil, "webhook_id": nil,
		"author": {"id": nil, "bot": nil},
	}) {
		return message, 0
	}
	return message, id
}

type musicNoticeJSONFields map[string]musicNoticeJSONFields

// encoding/json can merge duplicates and match fields case-insensitively.
// Reject duplicates and require exact key names for correlation fields.
func uniqueMusicNoticeJSONValue(decoder *json.Decoder, exactFields musicNoticeJSONFields) bool {
	token, err := decoder.Token()
	if err != nil {
		return false
	}
	switch token {
	case json.Delim('{'):
		keys := map[string]struct{}{}
		for decoder.More() {
			key, err := decoder.Token()
			name, ok := key.(string)
			if err != nil || !ok {
				return false
			}
			for field := range exactFields {
				if name != field && strings.EqualFold(name, field) {
					return false
				}
			}
			if _, duplicate := keys[name]; duplicate || !uniqueMusicNoticeJSONValue(decoder, exactFields[name]) {
				return false
			}
			keys[name] = struct{}{}
		}
	case json.Delim('['):
		for decoder.More() {
			if !uniqueMusicNoticeJSONValue(decoder, nil) {
				return false
			}
		}
	default:
		return true
	}
	_, err = decoder.Token()
	return err == nil
}

func (m musicNoticeDiscordMessage) ownedBy(botUserID string) bool {
	return m.Type != nil && *m.Type == disgodiscord.MessageTypeDefault && len(m.WebhookID) == 0 &&
		m.Author.Bot && m.Author.ID == botUserID
}

func (m musicNoticeDiscordMessage) matchesMarkerLine(markerLine string) bool {
	mention, line, ok := strings.Cut(m.Content, "\n")
	if !ok || line != markerLine {
		return false
	}
	requester, ok := strings.CutPrefix(mention, "<@")
	if !ok {
		return false
	}
	requester, ok = strings.CutSuffix(requester, ">")
	return ok && musicNoticeDiscordID(requester) != 0
}

func (r *disgoRuntime) readMusicNoticeDiscordMessages(ctx context.Context, channel, before snowflake.ID, limit int, allowDispatch func() bool) ([]json.RawMessage, error) {
	query := disgodiscord.QueryValues{"limit": limit}
	if before != 0 {
		query["before"] = before
	}
	raw, err := r.doMusicNoticeDiscordRequest(ctx, disgorest.GetMessages.Compile(query, channel), nil, allowDispatch)
	if err != nil {
		return nil, err
	}
	var messages []json.RawMessage
	if json.Unmarshal(raw, &messages) != nil || messages == nil || len(messages) > limit {
		return nil, errMusicNoticeDiscordResponse
	}
	return messages, nil
}

func (r *disgoRuntime) doMusicNoticeDiscordRequest(ctx context.Context, endpoint *disgorest.CompiledEndpoint, body any, allowDispatch func() bool) (json.RawMessage, error) {
	if r == nil || r.client == nil || r.client.Rest == nil {
		return nil, errMusicNoticeDiscordUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, musicNoticeRESTTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	refused := false
	// Disgo checks after the rate limiter's Wait on each attempt. It
	// retries only explicit 429s, so refusal leaves no possible create.
	check := disgorest.WithCheck(func() bool {
		refused = !allowDispatch()
		return !refused
	})
	var raw json.RawMessage
	if err := r.client.Rest.Do(endpoint, body, &raw, disgorest.WithCtx(ctx), check); err != nil {
		if refused && errors.Is(err, disgodiscord.ErrCheckFailed) {
			return nil, errMusicNoticeDiscordDispatchRefused
		}
		return nil, safeMusicNoticeDiscordError(err)
	}
	return raw, nil
}

func musicNoticeDiscordID(value string) snowflake.ID {
	id, err := parseDisgoSnowflake(value)
	if err != nil || id == 0 || id.String() != value {
		return 0
	}
	return id
}

func musicNoticeDiscordMarkerLine(marker string) string {
	if len(marker) != 32 {
		return ""
	}
	for _, c := range marker {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return ""
		}
	}
	return "||" + musicNoticeMarkerPrefix + marker + "||"
}

func safeMusicNoticeDiscordError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	// Keep the typed Discord status/code without retaining any request, URL,
	// response body, token, or raw transport/server error text.
	var restErr *disgorest.Error
	if errors.As(err, &restErr) && restErr != nil && restErr.Response != nil {
		status := restErr.Response.StatusCode
		response := &http.Response{StatusCode: status, Status: http.StatusText(status)}
		if info := classifyDiscordAPIError(err); info.hasRetryAfter {
			response.Header = make(http.Header)
			response.Header.Set("Retry-After", strconv.FormatFloat(info.retryAfter.Seconds(), 'f', -1, 64))
		}
		return &disgorest.Error{Code: restErr.Code, Response: response}
	}
	return errMusicNoticeDiscordRequest
}
