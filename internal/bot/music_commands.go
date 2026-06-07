package bot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

const (
	musicCommandColor        = 0x57F287
	musicCommandErrorColor   = 0xED4245
	musicCommandEmptyMessage = "검색어를 입력해 주세요."
	musicCommandIdleMessage  = "현재 재생 중인 음악이 없습니다."
	musicMetadataTimeout     = 15 * time.Second
	musicMaxTrackDuration    = 2 * time.Hour
)

var (
	errMusicLiveTrackUnsupported = errors.New("music live track unsupported")
	errMusicTrackTooLong         = errors.New("music track exceeds maximum duration")
)

type musicResolveRequest struct {
	Query         string
	RequestedByID string
}

func (b *Bot) handleMusicCommandInvocationHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, invocation poolBotCommandInvocation) {
	switch invocation.LeafName {
	case "재생":
		b.handleMusicPlayCommandHandle(handle, ctx, invocation.Options)
	case "정지":
		b.handleMusicStopCommandHandle(handle, ctx)
	case "건너뛰기":
		b.handleMusicSkipCommandHandle(handle, ctx)
	case "대기열":
		b.handleMusicQueueCommandHandle(handle, ctx)
	case "현재곡":
		b.handleMusicCurrentCommandHandle(handle, ctx)
	default:
		b.respondWithEmbedHandle(handle, "❌ 오류", "알 수 없는 음악 명령어입니다.", musicCommandErrorColor, true)
	}
}

func (b *Bot) handleMusicPlayCommandHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, options []*commandInteractionOption) {
	req, err := parseMusicPlayCommandRequest(options)
	if err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", musicCommandEmptyMessage, musicCommandErrorColor, true)
		return
	}
	if strings.TrimSpace(ctx.GuildID) == "" {
		b.respondWithEmbedHandle(handle, "❌ 오류", "서버에서만 사용할 수 있는 명령어입니다.", musicCommandErrorColor, true)
		return
	}
	voiceChannelID := b.currentMusicUserVoiceChannelID(ctx.GuildID, ctx.MemberUserID)
	if voiceChannelID == "" {
		b.respondWithEmbedHandle(handle, "❌ 오류", "먼저 음성 채널에 들어가 주세요.", musicCommandErrorColor, true)
		return
	}
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		return
	}
	if err := b.canAcceptMusicTrack(ctx.GuildID, voiceChannelID); err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", musicAdmissionErrorMessage(err), musicCommandErrorColor)
		return
	}
	releaseMetadataResolution, ok := b.reserveMusicMetadataResolution(ctx.GuildID)
	if !ok {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "노래 정보를 가져오는 중입니다. 잠시 후 다시 시도해 주세요.", musicCommandErrorColor)
		return
	}
	defer releaseMetadataResolution()

	commandCtx, cancel := context.WithTimeout(b.musicCommandContext(), musicMetadataTimeout)
	defer cancel()
	track, err := b.resolveMusicTrack(commandCtx, musicResolveRequest{Query: req.Query, RequestedByID: ctx.MemberUserID})
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "노래 정보를 가져오지 못했습니다.", musicCommandErrorColor)
		return
	}
	if err := validateMusicTrackPolicy(track); err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", musicTrackPolicyErrorMessage(err), musicCommandErrorColor)
		return
	}
	track.RequestedByID = strings.TrimSpace(ctx.MemberUserID)
	track.GuildID = strings.TrimSpace(ctx.GuildID)
	track.VoiceChannelID = voiceChannelID
	if err := b.enqueueMusicTrack(b.musicPlaybackContext(), ctx.GuildID, track); err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", musicAdmissionErrorMessage(err), musicCommandErrorColor)
		return
	}
	b.followUpWithEmbedHandle(handle, "🎵 대기열 추가", track.Title, musicCommandColor)
}

func (b *Bot) musicCommandContext() context.Context {
	if b != nil && b.lifecycleCtx != nil {
		return b.lifecycleCtx
	}
	return context.Background()
}

func (b *Bot) resolveMusicTrack(ctx context.Context, req musicResolveRequest) (music.Track, error) {
	if b != nil && b.resolveMusicTrackFn != nil {
		return b.resolveMusicTrackFn(ctx, req)
	}
	query := strings.TrimSpace(req.Query)
	if query == "" {
		return music.Track{}, fmt.Errorf("music query is empty")
	}
	metadata, err := youtube.ResolveMetadata(ctx, query, youtube.MetadataCommand{})
	if err != nil {
		return music.Track{}, err
	}
	return music.Track{
		URL:           metadata.URL,
		Title:         metadata.Title,
		Duration:      metadata.Duration,
		Thumbnail:     metadata.Thumbnail,
		Uploader:      metadata.Uploader,
		RequestedByID: strings.TrimSpace(req.RequestedByID),
		IsLive:        metadata.IsLive,
	}, nil
}

func validateMusicTrackPolicy(track music.Track) error {
	if track.IsLive {
		return errMusicLiveTrackUnsupported
	}
	duration, ok := parseMusicDuration(track.Duration)
	if ok && duration > musicMaxTrackDuration {
		return errMusicTrackTooLong
	}
	return nil
}

func musicTrackPolicyErrorMessage(err error) string {
	switch {
	case errors.Is(err, errMusicLiveTrackUnsupported):
		return "라이브 음악은 재생할 수 없습니다."
	case errors.Is(err, errMusicTrackTooLong):
		return "2시간을 초과하는 음악은 재생할 수 없습니다."
	default:
		return "노래를 재생할 수 없습니다."
	}
}

func musicAdmissionErrorMessage(err error) string {
	switch {
	case errors.Is(err, music.ErrVoiceChannelConflict):
		return "이미 다른 음성 채널에서 재생 중입니다."
	case errors.Is(err, music.ErrQueueFull):
		return "대기열이 가득 찼습니다."
	default:
		return "대기열에 추가하지 못했습니다."
	}
}

func parseMusicDuration(value string) (time.Duration, bool) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return 0, false
	}
	if seconds, err := time.ParseDuration(trimmed + "s"); err == nil {
		return seconds, true
	}
	parts := strings.Split(trimmed, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, false
	}
	total := 0
	for _, part := range parts {
		n := 0
		for _, r := range part {
			if r < '0' || r > '9' {
				return 0, false
			}
			n = n*10 + int(r-'0')
		}
		total = total*60 + n
	}
	return time.Duration(total) * time.Second, true
}

func (b *Bot) currentMusicUserVoiceChannelID(guildID, userID string) string {
	guildID = strings.TrimSpace(guildID)
	userID = strings.TrimSpace(userID)
	if b != nil && b.currentMusicUserVoiceChannelIDFn != nil {
		return strings.TrimSpace(b.currentMusicUserVoiceChannelIDFn(guildID, userID))
	}
	if guildID == "" || userID == "" {
		return ""
	}
	guild := b.ownedGuildState(guildID)
	for _, voiceState := range guildVoiceStates(guild) {
		if voiceStateUserID(voiceState) == userID {
			return voiceStateChannelID(voiceState)
		}
	}
	return ""
}

func (b *Bot) playMusicTrack(ctx context.Context, track music.Track) (err error) {
	if b != nil && b.playMusicTrackFn != nil {
		return b.playMusicTrackFn(ctx, track)
	}
	args, err := youtube.BuildStreamArgs(youtube.StreamRequest{URL: track.URL, Bitrate: 128})
	if err != nil {
		return err
	}
	stream, err := youtube.StartStream(ctx, youtube.StreamCommand{Binary: "yt-dlp", Args: args})
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := stream.Close(); closeErr != nil && !errors.Is(closeErr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("close youtube stream: %w", closeErr))
		}
	}()

	opus, err := startMusicOpusTranscode(ctx, musicOpusTranscodeCommand{Input: stream})
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := opus.Close(); closeErr != nil && !errors.Is(closeErr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("close music opus transcode: %w", closeErr))
		}
	}()

	return b.runMusicPlayback(ctx, musicPlaybackRequest{
		GuildID:        track.GuildID,
		VoiceChannelID: track.VoiceChannelID,
		OggOpus:        opus,
	})
}
