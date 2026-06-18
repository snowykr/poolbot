package bot

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestNewTTSIngressMessageHandleCapturesCore(t *testing.T) {
	message := &discordMessageCreate{Message: &discordMessage{
		ID:        "message-1",
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Type:      discordMessageTypeDefault,
		WebhookID: "webhook-1",
		Author:    &discordUser{ID: "user-1", Bot: true},
	}}

	handle := newTTSIngressMessageHandle(message)
	if handle.source != message || handle.message != message.Message {
		t.Fatal("expected handle to preserve source/message")
	}
	if handle.payload.Content != "" || len(handle.payload.MentionChannels) != 0 || len(handle.payload.Mentions) != 0 {
		t.Fatalf("unexpected payload content captured in handle: %+v", handle.payload)
	}
	if handle.payload.HasStickerItems || handle.payload.HasAttachments || handle.payload.HasEmbeds {
		t.Fatalf("unexpected payload flags captured in handle: %+v", handle.payload)
	}
	if handle.guildID != "guild-1" || handle.channelID != "channel-1" || handle.messageID != "message-1" {
		t.Fatalf("unexpected core ids in handle: %+v", handle)
	}
	if handle.authorID != "user-1" || !handle.hasAuthor || !handle.authorIsBot || handle.webhookID != "webhook-1" {
		t.Fatalf("unexpected author/webhook fields in handle: %+v", handle)
	}
	if handle.messageType != ttsIngressMessageTypeDefault {
		t.Fatalf("unexpected message type: %v", handle.messageType)
	}
}

func TestNewTTSIngressPayloadFromMessageCapturesCore(t *testing.T) {
	payload := newTTSIngressPayloadFromMessage(&discordMessage{
		Content:      "안녕 <#3003> <@2002>",
		StickerItems: []*discordStickerItem{{ID: "sticker-1"}},
		Attachments:  []*discordMessageAttachment{{ID: "attachment-1"}},
		Embeds:       []*discordMessageEmbed{{Title: "embed-1"}},
		MentionChannels: []*discordChannel{
			{ID: "3003", Name: "공지방"},
		},
		Mentions: []*discordUser{
			{ID: "2002", Username: "둘리유저"},
		},
	})

	if payload.Content != "안녕 <#3003> <@2002>" {
		t.Fatalf("unexpected payload content: %+v", payload)
	}
	if !payload.HasStickerItems || !payload.HasAttachments || !payload.HasEmbeds {
		t.Fatalf("expected payload flags to be captured: %+v", payload)
	}
	if len(payload.MentionChannels) != 1 || payload.MentionChannels[0].ID != "3003" || payload.MentionChannels[0].Name != "공지방" {
		t.Fatalf("unexpected payload mention channels: %+v", payload.MentionChannels)
	}
	if len(payload.Mentions) != 1 || payload.Mentions[0].ID != "2002" || payload.Mentions[0].Username != "둘리유저" {
		t.Fatalf("unexpected payload mentions: %+v", payload.Mentions)
	}
}

func TestOnMessageCreateAdmitsTTSWhenPoolBotSelected(t *testing.T) {
	b, session := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	voiceKey := tts.VoiceKeyGTTSKo
	configGeneration := int64(7)
	roleID := "1001"
	mentionedUserID := "2002"
	mentionedChannelID := "3003"

	setTTSIngressGuildRoles(t, session, "guild-1", []*discordRole{{ID: roleID, Name: "운영진"}})
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: configGeneration, Enabled: true}, nil
	}
	b.getTTSUserVoiceFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
		return &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: voiceKey}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		case "3003":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText, Name: "공지방"}, nil
		default:
			return nil, nil
		}
	}
	var jobs []*ttsIngressJob
	b.enqueueTTSIngressJobFn = func(job *ttsIngressJob) error {
		jobs = append(jobs, job)
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ID:              snowflakeID(time.Date(2026, time.April, 10, 10, 0, 0, 0, time.UTC)),
		GuildID:         "guild-1",
		ChannelID:       "tts-text",
		Content:         "안녕 https://pool.bot `print(1)` <#3003> <@&1001> <@2002> 😀 <:wave:123>",
		Author:          &discordUser{ID: "user-1", Username: "author"},
		Mentions:        []*discordUser{{ID: mentionedUserID, Username: "둘리유저"}},
		MentionRoles:    []string{roleID},
		MentionChannels: []*discordChannel{{ID: mentionedChannelID, Name: "공지방"}},
	}})

	if len(jobs) != 1 {
		t.Fatalf("expected exactly one TTS ingress job, got %d", len(jobs))
	}
	job := jobs[0]
	if job.GuildID != "guild-1" || job.TextChannelID != "tts-text" || job.AuthorID != "user-1" {
		t.Fatalf("unexpected admitted job identity: %+v", job)
	}
	if job.TargetVoiceChannelID != "voice-1" {
		t.Fatalf("expected snapshotted voice channel voice-1, got %+v", job)
	}
	if job.ConfigGeneration != configGeneration {
		t.Fatalf("expected config generation %d, got %+v", configGeneration, job)
	}
	if job.VoiceKey != tts.VoiceKeyGTTSKo {
		t.Fatalf("expected explicit stored voice key %q to survive ingress, got %+v", tts.VoiceKeyGTTSKo, job)
	}
	if job.NormalizedText != "안녕 링크 코드 공지방 채널 운영진 역할 둘리님" {
		t.Fatalf("unexpected normalized text: %q", job.NormalizedText)
	}
}

func TestBuildTTSIngressJobHandleRejectsDMWithoutDiscordWrapper(t *testing.T) {
	b := newTestBot()
	job, reason, _, err := b.buildTTSIngressJobHandle(ttsIngressMessageHandle{
		payload:     ttsIngressPayload{Content: "안녕"},
		messageID:   "message-1",
		channelID:   "dm-1",
		authorID:    "user-1",
		hasAuthor:   true,
		messageType: ttsIngressMessageTypeDefault,
	})
	if err != nil {
		t.Fatalf("buildTTSIngressJobHandle returned error: %v", err)
	}
	if job != nil {
		t.Fatalf("expected no job for DM handle, got %+v", job)
	}
	if reason != ttsIngressDropReasonDM {
		t.Fatalf("expected DM drop reason, got %q", reason)
	}
}

func TestBuildTTSIngressJobAllowsConfiguredE2EBotAuthor(t *testing.T) {
	b, session := newTTSIngressTestBot(t)
	b.config.TTSE2EAllowedBotAuthorID = "listener-bot"
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	configGeneration := int64(7)
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: configGeneration, Enabled: true}, nil
	}
	b.getTTSUserVoiceFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
		return &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: tts.VoiceKeyGTTSKo}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}
	if err := session.State.MemberAdd(&discordMember{GuildID: "guild-1", User: &discordUser{ID: "listener-bot", Username: "listener", Bot: true}}); err != nil {
		t.Fatalf("failed to add listener bot member: %v", err)
	}
	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to load guild state: %v", err)
	}
	guild.VoiceStates = append(guild.VoiceStates, &discordVoiceState{GuildID: "guild-1", UserID: "listener-bot", ChannelID: "voice-1"})

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		ID:        snowflakeID(time.Date(2026, time.April, 10, 10, 0, 0, 0, time.UTC)),
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕하세요",
		Author:    &discordUser{ID: "listener-bot", Username: "listener", Bot: true},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job == nil || reason != "" {
		t.Fatalf("expected configured E2E bot author to be admitted, got job=%+v reason=%q", job, reason)
	}
	if job.AuthorID != "listener-bot" || job.TargetVoiceChannelID != "voice-1" {
		t.Fatalf("unexpected admitted E2E bot job: %+v", job)
	}
}

func TestOnMessageCreateAdmitsTTSJobAfterCleanup(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	order := make([]string, 0, 2)

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.refreshInactiveLastActivityFn = func(guildID, channelID string, lastActivity *time.Time) error {
		order = append(order, "cleanup")
		if lastActivity == nil {
			t.Fatal("expected cleanup last-activity snapshot")
		}
		return nil
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}
	b.enqueueTTSIngressJobFn = func(job *ttsIngressJob) error {
		order = append(order, "tts")
		if job == nil || job.TargetVoiceChannelID != "voice-1" {
			t.Fatalf("unexpected admitted job: %+v", job)
		}
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ID:        snowflakeID(time.Date(2026, time.April, 10, 10, 5, 0, 0, time.UTC)),
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕하세요",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})

	if !slices.Equal(order, []string{"cleanup", "tts"}) {
		t.Fatalf("expected cleanup then TTS ingress order, got %v", order)
	}
}

func TestOnMessageCreateSkipsTTSAdmissionWhileCleanupRecoveryIsPending(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	recoveryWaitStarted := make(chan struct{}, 1)
	ttsConfigLookups := 0

	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return nil, fmt.Errorf("temporary db error")
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		select {
		case recoveryWaitStarted <- struct{}{}:
		default:
		}
		return false
	}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		ttsConfigLookups++
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}
	b.enqueueTTSIngressJobFn = func(job *ttsIngressJob) error {
		t.Fatalf("expected TTS ingress to be skipped while cleanup recovery is pending, got %+v", job)
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ID:        snowflakeID(time.Date(2026, time.April, 10, 10, 6, 0, 0, time.UTC)),
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕하세요",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})

	select {
	case <-recoveryWaitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected cleanup recovery to enter retry wait after config lookup failure")
	}
	if ttsConfigLookups != 0 {
		t.Fatalf("expected TTS config lookup to be skipped while cleanup recovery is pending, got %d lookups", ttsConfigLookups)
	}
}

func TestTTSNormalizeMessageContent(t *testing.T) {
	b, session := newTTSIngressTestBot(t)
	setTTSIngressGuildRoles(t, session, "guild-1", []*discordRole{{ID: "1001", Name: "운영진"}})
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID == "3003" {
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText, Name: "공지방"}, nil
		}
		return nil, nil
	}

	normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{
		Content:         "  테스트 https://pool.bot ```code``` <#3003> <@&1001> <@2002> 😀 <:wave:123>  ",
		Mentions:        []*discordUser{{ID: "2002", Username: "둘리유저"}},
		MentionRoles:    []string{"1001"},
		MentionChannels: []*discordChannel{{ID: "3003", Name: "공지방"}},
	})

	if normalized != "테스트 링크 코드 공지방 채널 운영진 역할 둘리님" {
		t.Fatalf("unexpected normalized content: %q", normalized)
	}
}

func TestTTSNormalizationDiscordTokenAliases(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}

	normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{
		Content:      "<#3003> <@&1001> <@2002>",
		Mentions:     []*discordUser{{ID: "2002"}},
		MentionRoles: []string{"1001"},
	})

	if normalized != "채널 역할 사용자님" {
		t.Fatalf("expected discord alias tokens, got %q", normalized)
	}
}

func TestTTSNormalizeMessageContentMapsHangulJamoSequences(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}

	normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{Content: "ㅋㅋㅋㅋㅋㅋ ㅠㅠ ㅎㅎㅎ"})

	if normalized != "키키키키키키 유유 히히히" {
		t.Fatalf("unexpected normalized laughter content: %q", normalized)
	}
}

func TestTTSNormalizeMessageContentExpandsMixedHangulJamoSequence(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}

	normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{Content: "ㅋㅎㅜ"})

	if normalized != "키히우" {
		t.Fatalf("unexpected mixed jamo normalization: %q", normalized)
	}
}

func TestTTSNormalizeMessageContentNormalizesSingleHangulJamo(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}

	normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{Content: "ㅋ"})

	if normalized != "키" {
		t.Fatalf("unexpected single jamo normalization: %q", normalized)
	}
}

func TestTTSNormalizeMessageContentMapsSemicolonToSpokenAlias(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}

	tests := []struct {
		name    string
		content string
		want    string
	}{
		{name: "single semicolon", content: ";", want: "땀"},
		{name: "embedded semicolon", content: "안녕;하세요", want: "안녕 땀 하세요"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{Content: tt.content})
			if normalized != tt.want {
				t.Fatalf("expected %q to normalize as %q, got %q", tt.content, tt.want, normalized)
			}
		})
	}
}

func TestTTSNormalizeMessageContentPreservesOldDenylistPunctuationInSpeakableText(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}

	normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{Content: "기호 = @ { $ & + < > ` | } 유지"})

	if normalized != "기호 = @ { $ & + < > ` | } 유지" {
		t.Fatalf("expected old denylist punctuation to be preserved, got %q", normalized)
	}
}

func TestTTSNormalizeMessageContentKeepsSupportedPunctuation(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}

	normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{Content: "안녕! 괜찮아? (정상)"})

	if normalized != "안녕! 괜찮아? (정상)" {
		t.Fatalf("unexpected supported punctuation normalization: %q", normalized)
	}
}

func TestTTSNormalizeMessageContentDropsPunctuationOnlyMessage(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}

	tests := []struct {
		name    string
		content string
	}{
		{name: "equals period", content: "=."},
		{name: "dollar symbols", content: "$$$"},
		{name: "at signs", content: "@@@"},
		{name: "ellipsis", content: "..."},
		{name: "bangs", content: "!!!"},
		{name: "parens", content: "()"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{Content: tt.content})
			if normalized != "" {
				t.Fatalf("expected punctuation-only message %q to normalize empty, got %q", tt.content, normalized)
			}
		})
	}
}

func TestBuildTTSIngressJobRejectsPunctuationOnlyTextBeforeEnqueue(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.getTTSUserVoiceFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
		t.Fatalf("punctuation-only text should drop before voice lookup, got guild=%s user=%s", guildID, userID)
		return nil, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "$$$",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job != nil || reason != ttsIngressDropReasonNormalizedEmpty {
		t.Fatalf("expected punctuation-only text to drop as normalized_empty, got job=%+v reason=%s", job, reason)
	}
}

func TestTTSNormalizeMessageContentDropsWhitespaceOnlyMessage(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}

	normalized := b.normalizeTTSMessageContent("guild-1", &discordMessage{Content: "  \t \n  "})

	if normalized != "" {
		t.Fatalf("expected whitespace-only message to normalize empty, got %q", normalized)
	}
}

func TestTTSIngressVoiceKeyForUserUsesExplicitVoiceResolutionMatrix(t *testing.T) {
	tests := []struct {
		name       string
		defaultKey string
		voiceKey   string
		want       string
	}{
		{name: "empty runtime default resolves to edge female", defaultKey: "", voiceKey: "", want: tts.VoiceKeyEdgeFemale},
		{name: "invalid runtime default resolves to edge female", defaultKey: "kr-custom", voiceKey: "", want: tts.VoiceKeyEdgeFemale},
		{name: "legacy alias default resolves to edge female", defaultKey: tts.LegacyVoiceKeyKRDefault, voiceKey: "", want: tts.VoiceKeyEdgeFemale},
		{name: "explicit edge female survives", defaultKey: tts.VoiceKeyEdgeMale, voiceKey: tts.VoiceKeyEdgeFemale, want: tts.VoiceKeyEdgeFemale},
		{name: "explicit edge male survives", defaultKey: tts.VoiceKeyEdgeFemale, voiceKey: tts.VoiceKeyEdgeMale, want: tts.VoiceKeyEdgeMale},
		{name: "explicit gtts ko survives", defaultKey: tts.VoiceKeyEdgeFemale, voiceKey: tts.VoiceKeyGTTSKo, want: tts.VoiceKeyGTTSKo},
		{name: "legacy stored voice resolves to edge female", defaultKey: tts.VoiceKeyEdgeMale, voiceKey: tts.LegacyVoiceKeyKRDefault, want: tts.VoiceKeyEdgeFemale},
		{name: "invalid stored voice resolves to edge female", defaultKey: tts.VoiceKeyEdgeMale, voiceKey: "kr-custom", want: tts.VoiceKeyEdgeFemale},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			b.config = &config.Config{TTSDefaultVoiceKey: tt.defaultKey}
			b.getTTSUserVoiceFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
				if tt.voiceKey == "" {
					return nil, nil
				}
				return &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: tt.voiceKey}, nil
			}

			voiceKey, err := b.ttsIngressVoiceKeyForUser("guild-1", "user-1")
			if err != nil {
				t.Fatalf("ttsIngressVoiceKeyForUser returned error: %v", err)
			}
			if voiceKey != tt.want {
				t.Fatalf("expected resolved voice key %q, got %q", tt.want, voiceKey)
			}
		})
	}
}

func TestTTSIngressVoiceKeyForUserKeepsSeparateVoicesPerUser(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}
	b.getTTSUserVoiceFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
		switch userID {
		case "user-a":
			return &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: tts.VoiceKeyEdgeFemale}, nil
		case "user-b":
			return &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: tts.VoiceKeyEdgeMale}, nil
		default:
			return nil, nil
		}
	}

	voiceA, err := b.ttsIngressVoiceKeyForUser("guild-1", "user-a")
	if err != nil {
		t.Fatalf("ttsIngressVoiceKeyForUser returned error for user-a: %v", err)
	}
	voiceB, err := b.ttsIngressVoiceKeyForUser("guild-1", "user-b")
	if err != nil {
		t.Fatalf("ttsIngressVoiceKeyForUser returned error for user-b: %v", err)
	}
	if voiceA != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected user-a voice %q, got %q", tts.VoiceKeyEdgeFemale, voiceA)
	}
	if voiceB != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected user-b voice %q, got %q", tts.VoiceKeyEdgeMale, voiceB)
	}
}

func TestOnMessageCreateIgnoresDMForTTS(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	called := false
	b.enqueueTTSIngressJobFn = func(job *ttsIngressJob) error {
		called = true
		return nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, Type: discordChannelTypeDM}, nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ChannelID: "dm-1",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})

	if called {
		t.Fatal("expected DM message to be ignored for TTS ingress")
	}
}

func TestOnMessageCreateIgnoresThreadForTTS(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "thread-1"
	selectedBotUserID := "poolbot"
	called := false

	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "thread-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildPublicThread}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}
	b.enqueueTTSIngressJobFn = func(job *ttsIngressJob) error {
		called = true
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "thread-1",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})

	if called {
		t.Fatal("expected thread message to be ignored for TTS ingress")
	}
}

func TestOnMessageCreateIgnoresStageChannelAuthor(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildStageVoice}, nil
		default:
			return nil, nil
		}
	}

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job != nil || reason != ttsIngressDropReasonStageVoice {
		t.Fatalf("expected stage-channel drop, got job=%+v reason=%s", job, reason)
	}
}

func TestOnMessageCreateIgnoresAttachmentOnlyTTSMessage(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		GuildID:     "guild-1",
		ChannelID:   "tts-text",
		Content:     " ",
		Author:      &discordUser{ID: "user-1", Username: "author"},
		Attachments: []*discordMessageAttachment{{ID: "attachment-1"}},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job != nil || reason != ttsIngressDropReasonAttachmentOnly {
		t.Fatalf("expected attachment-only drop, got job=%+v reason=%s", job, reason)
	}
}

func TestOnMessageCreateRejectsCrossChannelTTSConflict(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-2" }
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job != nil || reason != ttsIngressDropReasonVoiceChannelConflict {
		t.Fatalf("expected cross-channel conflict drop, got job=%+v reason=%s", job, reason)
	}
}

func TestOnMessageCreateDropsWhenVoiceStateUnavailable(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{{GuildID: "guild-1", User: &discordUser{ID: "user-1", Username: "author"}}},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "user-1", ChannelID: ""}},
	)
	session.State.User = &discordUser{ID: "poolbot", Username: "PoolBot"}
	bindTestDiscordSession(b, session)
	ttsChannelID := "tts-text"
	selectedBotUserID := "poolbot"
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID == "tts-text" {
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		}
		return nil, nil
	}

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job != nil || reason != ttsIngressDropReasonVoiceStateUnavailable {
		t.Fatalf("expected voice-state-unavailable drop, got job=%+v reason=%s", job, reason)
	}
}

func TestOnMessageCreateDropsTTSWhenSelectedBotUnconfigured(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, Enabled: true}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job != nil || reason != ttsIngressDropReasonSelectedBotUnconfigured {
		t.Fatalf("expected selected-bot-unconfigured drop, got job=%+v reason=%s", job, reason)
	}
}

func TestOnMessageCreateDropsTTSWhenExternalBotSelected(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "external-bot"
	voiceLookupCalled := false
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.getTTSUserVoiceFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
		voiceLookupCalled = true
		return &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: tts.VoiceKeyEdgeMale}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "tts-text":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildText}, nil
		case "voice-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		default:
			return nil, nil
		}
	}

	job, reason, _, err := b.buildTTSIngressJob(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})
	if err != nil {
		t.Fatalf("buildTTSIngressJob returned error: %v", err)
	}
	if job != nil || reason != ttsIngressDropReasonSelectedBotExternal {
		t.Fatalf("expected external-bot drop, got job=%+v reason=%s", job, reason)
	}
	if voiceLookupCalled {
		t.Fatal("expected selected_bot_external gating to drop before user voice lookup")
	}
}

func TestTTSIngressDropLogFieldsIncludeSelectedBotContext(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "external-bot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}

	fields := b.ttsIngressDropLogFieldsHandle(newTTSIngressMessageHandle(&discordMessageCreate{Message: &discordMessage{
		ID:        "message-1",
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}}), ttsIngressDropReasonSelectedBotExternal, nil)

	if fields["selected_bot_user_id"] != selectedBotUserID {
		t.Fatalf("expected selected bot user ID in drop log fields, got %+v", fields)
	}
	if fields["self_bot_user_id"] != "poolbot" {
		t.Fatalf("expected self bot user ID in drop log fields, got %+v", fields)
	}
	if fields["configured_tts_channel_id"] != ttsChannelID {
		t.Fatalf("expected configured TTS channel ID in drop log fields, got %+v", fields)
	}
}

func TestHandleTTSIngressDoesNotRefetchConfigForStructuredDropContext(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "external-bot"
	configLookups := 0

	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		configLookups++
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}

	b.handleTTSIngress(&discordMessageCreate{Message: &discordMessage{
		ID:        "message-1",
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕",
		Author:    &discordUser{ID: "user-1", Username: "author"},
	}})

	if configLookups != 1 {
		t.Fatalf("expected single TTS config lookup for structured drop context, got %d", configLookups)
	}
}

func TestHandleTTSIngressHandleDoesNotRefetchConfigForStructuredDropContext(t *testing.T) {
	b, _ := newTTSIngressTestBot(t)
	ttsChannelID := "tts-text"
	selectedBotUserID := "external-bot"
	configLookups := 0

	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		configLookups++
		return &models.TTSChannel{GuildID: guildID, ChannelID: &ttsChannelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}

	b.handleTTSIngressHandle(ttsIngressMessageHandle{
		message:     &discordMessage{ID: "message-1", GuildID: "guild-1", ChannelID: "tts-text", Content: "안녕", Type: discordMessageTypeDefault, Author: &discordUser{ID: "user-1", Username: "author"}},
		guildID:     "guild-1",
		channelID:   "tts-text",
		messageID:   "message-1",
		authorID:    "user-1",
		hasAuthor:   true,
		messageType: ttsIngressMessageTypeDefault,
	})

	if configLookups != 1 {
		t.Fatalf("expected single TTS config lookup for handle-aware structured drop context, got %d", configLookups)
	}
}

func TestNormalizeTTSMessageContentPayloadMatchesMessageWrapper(t *testing.T) {
	b, session := newTTSIngressTestBot(t)
	roleID := "1001"
	mentionedUserID := "2002"
	mentionedChannelID := "3003"

	setTTSIngressGuildRoles(t, session, "guild-1", []*discordRole{{ID: roleID, Name: "운영진"}})
	message := &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "tts-text",
		Content:   "안녕 https://pool.bot `print(1)` <#3003> <@&1001> <@2002> 😀 <:wave:123>",
		Author:    &discordUser{ID: "user-1", Username: "author"},
		Mentions: []*discordUser{
			{ID: mentionedUserID, Username: "둘리유저"},
		},
		MentionChannels: []*discordChannel{
			{ID: mentionedChannelID, Name: "공지방"},
		},
	}

	fromMessage := b.normalizeTTSMessageContent("guild-1", message)
	fromPayload := b.normalizeTTSMessageContentPayload("guild-1", newTTSIngressPayloadFromMessage(message))
	if fromPayload != fromMessage {
		t.Fatalf("expected payload normalization to match message normalization: payload=%q message=%q", fromPayload, fromMessage)
	}
}

func newTTSIngressTestBot(t *testing.T) (*Bot, *discordSession) {
	t.Helper()
	b := newTestBot()
	b.config = &config.Config{TTSDefaultVoiceKey: tts.LegacyVoiceKeyKRDefault}
	session := newTTSReconcileSession(t, "guild-1",
		[]*discordMember{
			{GuildID: "guild-1", User: &discordUser{ID: "user-1", Username: "author"}},
			{GuildID: "guild-1", User: &discordUser{ID: "2002", Username: "둘리유저"}, Nick: "둘리"},
		},
		[]*discordVoiceState{{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1"}},
	)
	session.State.User = &discordUser{ID: "poolbot", Username: "PoolBot"}
	bindTestDiscordSession(b, session)
	return b, session
}

func setTTSIngressGuildRoles(t *testing.T, session *discordSession, guildID string, roles []*discordRole) {
	t.Helper()
	guild, err := session.State.Guild(guildID)
	if err != nil {
		t.Fatalf("failed to load guild %s from session state: %v", guildID, err)
	}
	guild.Roles = roles
}
func TestOnMessageCreateSameChannelMusicURLSkipsTTSDefensively(t *testing.T) {
	b, session := newTTSIngressTestBot(t)
	channelID := "shared-text"
	selectedBotUserID := "poolbot"
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) { return nil, nil }
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, Enabled: true}, nil
	}
	b.getMusicPanelConfigFn = func(guildID string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: guildID, ChannelID: &channelID, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
	var jobs []*ttsIngressJob
	b.enqueueTTSIngressJobFn = func(job *ttsIngressJob) error {
		jobs = append(jobs, job)
		return nil
	}
	deleted := ""
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		deleted = messageID
		return nil
	}
	session.CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
		return &discordMessage{ID: "notice-1"}, nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ID:        snowflakeID(time.Date(2026, time.April, 10, 10, 0, 0, 0, time.UTC)),
		GuildID:   "guild-1",
		ChannelID: channelID,
		Content:   "https://www.youtube.com/watch?v=track",
		Author:    &discordUser{ID: "user-1", Username: "author"},
		Type:      discordMessageTypeDefaultRaw,
	}})

	if len(jobs) != 0 {
		t.Fatalf("expected consumed music URL to skip TTS, got jobs=%d", len(jobs))
	}
	if deleted == "" {
		t.Fatal("expected consumed music URL message to be deleted")
	}
}
