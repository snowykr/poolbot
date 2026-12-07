package bot

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

const (
	musicCommandColor             = 0x57F287
	musicCommandErrorColor        = 0xED4245
	musicCommandEmptyMessage      = "검색어를 입력해 주세요."
	musicCommandIdleMessage       = "현재 재생 중인 음악이 없습니다."
	musicCountryRestrictedMessage = "풀봇 서버가 위치한 국가에서 재생 불가능한 영상입니다."
	musicMetadataTimeout          = 15 * time.Second
	musicStreamBitrateKbps        = 128
	musicDownloadStartupRunway    = 30 * time.Second
	musicDownloadPrebufferTimeout = 60 * time.Second
)

const (
	musicPanelFullQueueMessage    = "대기열이 25곡으로 가득 차서 추가할 수 없습니다."
	musicPanelMissingVoiceMessage = "먼저 음성 채널에 들어가 주세요."
	musicPanelStaleStateMessage   = "음악 패널 상태가 변경되었습니다. 다시 시도해 주세요."
	musicPanelWrongChannelMessage = "설정된 음악 채널의 패널에서만 사용할 수 있습니다."
	musicPanelUnauthorizedMessage = "현재 음악 음성 채널에 있는 사용자만 조작할 수 있습니다."
)

var (
	errMusicLiveTrackUnsupported      = errors.New("music live track unsupported")
	errMusicMetadataResolutionPending = errors.New("music metadata resolution already in progress")
	errMusicUserVoiceChannelRequired  = errors.New("music user voice channel required")
	musicQueueItemSequence            atomic.Uint64
)

type musicResolveRequest struct {
	Query         string
	RequestedByID string
}

type musicAddTrackRequest struct {
	GuildID                 string
	UserID                  string
	VoiceChannelID          string
	Query                   string
	Source                  string
	PlaybackFailureNotifier func(music.Track)
}
type musicAddResolvedTrackRequest struct {
	GuildID                 string
	UserID                  string
	VoiceChannelID          string
	Track                   music.Track
	Source                  string
	PlaybackFailureNotifier func(music.Track)
}

type musicSearchRequest struct {
	Query   string
	Source  string
	GuildID string
	UserID  string
}

type musicSearchStats struct {
	RawEntryCount           int
	ValidMetadataCount      int
	InvalidPayloadDropCount int
	PolicyFilteredCount     int
	PlayableCount           int
}

type musicSearchResult struct {
	Tracks []music.Track
	Stats  musicSearchStats
}

func (b *Bot) handleMusicCommandInvocationHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, invocation poolBotCommandInvocation) {
	switch invocation.LeafName {
	case "채널":
		b.handleMusicChannelCommandHandle(handle, ctx, invocation.Options)
	default:
		b.respondWithEmbedHandle(handle, "❌ 오류", "알 수 없는 음악 명령어입니다.", musicCommandErrorColor, true)
	}
}

func (b *Bot) handleMusicChannelCommandHandle(handle commandInteractionHandle, ctx poolBotInteractionContext, options []*commandInteractionOption) {
	if err := b.respondInteractionDeferredHandle(handle); err != nil {
		b.respondWithEmbedHandle(handle, "❌ 오류", "명령어 처리 중 오류가 발생했습니다.", musicCommandErrorColor, true)
		return
	}

	req, err := parseMusicChannelCommandRequest(options)
	if err != nil {
		b.followUpWithEmbedHandle(handle, "❌ 오류", commandInputErrorDescription(err), musicCommandErrorColor)
		return
	}

	channel, err := b.getChannel(req.ChannelID)
	if err != nil || !channelIsGuildText(channel) || strings.TrimSpace(channel.GuildID) != strings.TrimSpace(ctx.GuildID) {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "채널을 찾을 수 없습니다.", musicCommandErrorColor)
		return
	}
	if conflicts, err := b.ttsChannelConflictsWithMusicChannel(channel.GuildID, channel.ID); err != nil {
		logger.Error("Failed to verify TTS/music channel separation for guild %s: %v", channel.GuildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "TTS 채널과 음악 채널 분리 여부를 확인하지 못했습니다. 잠시 후 다시 시도해 주세요.", musicCommandErrorColor)
		return
	} else if conflicts {
		b.followUpWithEmbedHandle(handle, "❌ 오류", "이 채널은 이미 TTS 채널로 설정되어 있습니다. 음악 채널은 TTS 채널과 다른 텍스트 채널을 선택해 주세요.", musicCommandErrorColor)
		return
	}
	previousConfig, _ := b.getMusicPanelConfig(channel.GuildID)
	if err := b.upsertMusicChannelID(channel.GuildID, channel.ID); err != nil {
		logger.Error("Failed to save music channel config for guild %s: %v", channel.GuildID, err)
		b.followUpWithEmbedHandle(handle, "❌ 오류", "음악 채널 설정을 저장하지 못했습니다.", musicCommandErrorColor)
		return
	}

	if _, err := b.ensureMusicPanel(channel.GuildID); err != nil {
		logger.Warn("Failed to ensure music panel for guild %s: %v", channel.GuildID, err)
	}
	if previousConfig != nil && previousConfig.ChannelID != nil && strings.TrimSpace(*previousConfig.ChannelID) != strings.TrimSpace(channel.ID) && previousConfig.PanelMessageID != nil && strings.TrimSpace(*previousConfig.PanelMessageID) != "" {
		if runtime := b.resolveDiscordRuntime(); runtime != nil {
			_ = runtime.ChannelMessageDelete(strings.TrimSpace(*previousConfig.ChannelID), strings.TrimSpace(*previousConfig.PanelMessageID))
		}
	}
	b.followUpWithEmbedHandle(handle, "🎵 음악 채널 설정 완료", fmt.Sprintf("**선택한 채널**: %s\n\n설정이 저장되었습니다.", channel.Mention()), musicCommandColor)
}

func (b *Bot) addMusicTrack(ctx context.Context, req musicAddTrackRequest) (music.Track, error) {
	guildID := strings.TrimSpace(req.GuildID)
	userID := strings.TrimSpace(req.UserID)
	voiceChannelID := strings.TrimSpace(req.VoiceChannelID)
	query := strings.TrimSpace(req.Query)
	if guildID == "" {
		return music.Track{}, fmt.Errorf("music guild id is empty")
	}
	if voiceChannelID == "" {
		return music.Track{}, errMusicUserVoiceChannelRequired
	}
	metadataStartedAt := time.Now()
	queryKind := musicQueryLogKind(query)
	queryFingerprint := musicQueryFingerprint(query)
	if err := b.canAcceptMusicTrack(guildID, voiceChannelID); err != nil {
		logMusicAddTrackFailure(req, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, "admission_rejected", time.Since(metadataStartedAt), err)
		return music.Track{}, err
	}
	releaseMetadataResolution, ok := b.reserveMusicMetadataResolution(guildID)
	if !ok {
		logMusicAddTrackFailure(req, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, "metadata_busy", time.Since(metadataStartedAt), errMusicMetadataResolutionPending)
		return music.Track{}, errMusicMetadataResolutionPending
	}
	defer releaseMetadataResolution()

	logger.Info("event=%q action=%q source=%q outcome=%q guild_id=%q user_id=%q voice_channel_id=%q query_kind=%q query_length=%q query_fingerprint=%q", "music_admission", "add_track", musicAdmissionLogSource(req.Source), "metadata_start", guildID, userID, voiceChannelID, queryKind, fmt.Sprintf("%d", len(query)), queryFingerprint)
	track, err := b.resolveMusicTrack(ctx, musicResolveRequest{Query: query, RequestedByID: userID})
	if err != nil {
		logMusicAddTrackFailure(req, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, "metadata_failure", time.Since(metadataStartedAt), err)
		return music.Track{}, err
	}
	if err := validateMusicTrackPolicy(track); err != nil {
		logMusicAddTrackFailure(req, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, "policy_rejected", time.Since(metadataStartedAt), err)
		return music.Track{}, err
	}
	if err := context.Cause(ctx); err != nil {
		logMusicAddTrackFailure(req, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, "request_cancelled", time.Since(metadataStartedAt), err)
		return music.Track{}, err
	}
	track.RequestedByID = userID
	track.GuildID = guildID
	track.VoiceChannelID = voiceChannelID
	track.QueueItemID = ensureMusicQueueItemID(track.QueueItemID)
	notifierRegistered := false
	if req.PlaybackFailureNotifier != nil {
		req.PlaybackFailureNotifier(track)
		notifierRegistered = true
	}
	if err := b.enqueueMusicTrack(b.musicPlaybackContext(), guildID, track); err != nil {
		if notifierRegistered {
			b.discardLastMusicPlaybackFailureNotifierForTrack(track)
		}
		logMusicAddTrackFailure(req, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, "enqueue_failure", time.Since(metadataStartedAt), err)
		return music.Track{}, err
	}
	logger.Info("event=%q action=%q source=%q outcome=%q guild_id=%q user_id=%q voice_channel_id=%q query_kind=%q query_fingerprint=%q duration_ms=%q", "music_admission", "add_track", musicAdmissionLogSource(req.Source), "queued", guildID, userID, voiceChannelID, queryKind, queryFingerprint, fmt.Sprintf("%d", time.Since(metadataStartedAt).Milliseconds()))
	return track, nil
}

func (b *Bot) enqueueResolvedMusicTrack(req musicAddResolvedTrackRequest) (music.Track, error) {
	guildID := strings.TrimSpace(req.GuildID)
	userID := strings.TrimSpace(req.UserID)
	voiceChannelID := strings.TrimSpace(req.VoiceChannelID)
	track := req.Track
	query := strings.TrimSpace(track.URL)
	startedAt := time.Now()
	queryKind := musicQueryLogKind(query)
	queryFingerprint := musicQueryFingerprint(query)
	logReq := musicAddTrackRequest{
		GuildID:        guildID,
		UserID:         userID,
		VoiceChannelID: voiceChannelID,
		Query:          query,
		Source:         req.Source,
	}
	if guildID == "" {
		return music.Track{}, fmt.Errorf("music guild id is empty")
	}
	if voiceChannelID == "" {
		return music.Track{}, errMusicUserVoiceChannelRequired
	}
	if userID == "" {
		return music.Track{}, fmt.Errorf("music user id is empty")
	}
	if err := b.canAcceptMusicTrack(guildID, voiceChannelID); err != nil {
		logMusicAddTrackFailure(logReq, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, "admission_rejected", time.Since(startedAt), err)
		return music.Track{}, err
	}
	if err := validateMusicTrackPolicy(track); err != nil {
		logMusicAddTrackFailure(logReq, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, "policy_rejected", time.Since(startedAt), err)
		return music.Track{}, err
	}
	track.RequestedByID = userID
	track.GuildID = guildID
	track.VoiceChannelID = voiceChannelID
	track.QueueItemID = ensureMusicQueueItemID(track.QueueItemID)
	notifierRegistered := false
	if req.PlaybackFailureNotifier != nil {
		req.PlaybackFailureNotifier(track)
		notifierRegistered = true
	}
	if err := b.enqueueMusicTrack(b.musicPlaybackContext(), guildID, track); err != nil {
		if notifierRegistered {
			b.discardLastMusicPlaybackFailureNotifierForTrack(track)
		}
		logMusicAddTrackFailure(logReq, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, "enqueue_failure", time.Since(startedAt), err)
		return music.Track{}, err
	}
	logger.Info("event=%q action=%q source=%q outcome=%q guild_id=%q user_id=%q voice_channel_id=%q query_kind=%q query_fingerprint=%q duration_ms=%q", "music_admission", "add_track", musicAdmissionLogSource(req.Source), "queued", guildID, userID, voiceChannelID, queryKind, queryFingerprint, fmt.Sprintf("%d", time.Since(startedAt).Milliseconds()))
	return track, nil
}

func logMusicAddTrackFailure(req musicAddTrackRequest, guildID, userID, voiceChannelID, queryKind, queryFingerprint, query, outcome string, duration time.Duration, err error) {
	message := "event=%q action=%q source=%q outcome=%q guild_id=%q user_id=%q voice_channel_id=%q query_kind=%q query_fingerprint=%q duration_ms=%q"
	args := []interface{}{"music_admission", "add_track", musicAdmissionLogSource(req.Source), outcome, guildID, userID, voiceChannelID, queryKind, queryFingerprint, fmt.Sprintf("%d", duration.Milliseconds())}
	message, args = appendMusicOperatorErrorFields(message, args, err, "youtube_metadata", "resolve_metadata", query)
	logger.Error(message, args...)
}

func musicAdmissionLogSource(source string) string {
	source = strings.TrimSpace(source)
	if source == "" {
		return "unknown"
	}
	return source
}

const musicStopInProgressMessage = "이전 재생을 정지하는 중입니다. 잠시 후 다시 시도해 주세요."

func musicAddTrackErrorMessage(err error) string {
	switch {
	case errors.Is(err, errMusicMetadataResolutionPending):
		return "노래 정보를 가져오는 중입니다. 잠시 후 다시 시도해 주세요."
	case errors.Is(err, errMusicUserVoiceChannelRequired):
		return musicPanelMissingVoiceMessage
	case errors.Is(err, errMusicLiveTrackUnsupported):
		return musicTrackPolicyErrorMessage(err)
	case errors.Is(err, music.ErrStopInProgress), errors.Is(err, music.ErrQueueFull), errors.Is(err, music.ErrVoiceChannelConflict), errors.Is(err, errMusicDiscordTokenUnconfigured), errors.Is(err, errMusicDisgoVoiceManagerUnavailable):
		return musicAdmissionErrorMessage(err)
	default:
		return musicMetadataErrorMessage(err)
	}
}

func musicPanelAdmissionErrorMessage(err error) string {
	switch {
	case errors.Is(err, music.ErrQueueFull):
		return musicPanelFullQueueMessage
	case errors.Is(err, errMusicDiscordTokenUnconfigured):
		return musicAdmissionErrorMessage(err)
	default:
		return musicAddTrackErrorMessage(err)
	}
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

func (b *Bot) searchMusicTracksWithStats(ctx context.Context, req musicSearchRequest) (musicSearchResult, error) {
	query := strings.TrimSpace(req.Query)
	startedAt := time.Now()
	logger.Info("event=%q action=%q source=%q outcome=%q guild_id=%q user_id=%q query_kind=%q query_length=%q query_fingerprint=%q", "music_search", "search_tracks", musicAdmissionLogSource(req.Source), "search_start", strings.TrimSpace(req.GuildID), strings.TrimSpace(req.UserID), musicQueryLogKind(query), fmt.Sprintf("%d", len(query)), musicQueryFingerprint(query))
	if b != nil && b.searchMusicTracksFn != nil {
		tracks, err := b.searchMusicTracksFn(ctx, query)
		stats := musicSearchStats{RawEntryCount: len(tracks), ValidMetadataCount: len(tracks), PlayableCount: len(tracks)}
		b.logMusicSearchResult(req, stats, time.Since(startedAt), err)
		return musicSearchResult{Tracks: tracks, Stats: stats}, err
	}
	metadataResult, err := youtube.SearchMetadataWithStats(ctx, query, 5, youtube.MetadataCommand{})
	if err != nil {
		b.logMusicSearchResult(req, musicSearchStats{}, time.Since(startedAt), err)
		return musicSearchResult{}, err
	}
	tracks := musicTracksFromMetadata(metadataResult.Results)
	filteredTracks, policyFilteredCount := filterPlayableMusicTracksWithStats(tracks)
	stats := musicSearchStats{
		RawEntryCount:           metadataResult.Stats.RawEntryCount,
		ValidMetadataCount:      metadataResult.Stats.ValidMetadataCount,
		InvalidPayloadDropCount: metadataResult.Stats.InvalidPayloadDropCount,
		PolicyFilteredCount:     policyFilteredCount,
		PlayableCount:           len(filteredTracks),
	}
	b.logMusicSearchResult(req, stats, time.Since(startedAt), nil)
	return musicSearchResult{Tracks: filteredTracks, Stats: stats}, nil
}

func musicTracksFromMetadata(metadataResults []youtube.Metadata) []music.Track {
	tracks := make([]music.Track, 0, len(metadataResults))
	for _, metadata := range metadataResults {
		tracks = append(tracks, music.Track{
			URL:       metadata.URL,
			Title:     metadata.Title,
			Duration:  metadata.Duration,
			Thumbnail: metadata.Thumbnail,
			Uploader:  metadata.Uploader,
			IsLive:    metadata.IsLive,
		})
	}
	return tracks
}

func filterPlayableMusicTracks(tracks []music.Track) []music.Track {
	filtered, _ := filterPlayableMusicTracksWithStats(tracks)
	return filtered
}

func filterPlayableMusicTracksWithStats(tracks []music.Track) ([]music.Track, int) {
	filtered := make([]music.Track, 0, len(tracks))
	policyFilteredCount := 0
	for _, track := range tracks {
		if err := validateMusicTrackPolicy(track); err != nil {
			policyFilteredCount++
			continue
		}
		filtered = append(filtered, track)
	}
	return filtered, policyFilteredCount
}

func validateMusicTrackPolicy(track music.Track) error {
	if track.IsLive {
		return errMusicLiveTrackUnsupported
	}
	return nil
}
func (b *Bot) logMusicSearchResult(req musicSearchRequest, stats musicSearchStats, duration time.Duration, err error) {
	outcome := classifyMusicSearchOutcome(stats, err)
	message := "event=%q action=%q source=%q outcome=%q guild_id=%q user_id=%q query_kind=%q query_length=%q query_fingerprint=%q duration_ms=%q raw_entry_count=%q valid_metadata_count=%q invalid_payload_drop_count=%q policy_filtered_count=%q playable_count=%q"
	args := []interface{}{
		"music_search",
		"search_tracks",
		musicAdmissionLogSource(req.Source),
		outcome,
		strings.TrimSpace(req.GuildID),
		strings.TrimSpace(req.UserID),
		musicQueryLogKind(req.Query),
		fmt.Sprintf("%d", len(strings.TrimSpace(req.Query))),
		musicQueryFingerprint(req.Query),
		fmt.Sprintf("%d", duration.Milliseconds()),
		fmt.Sprintf("%d", stats.RawEntryCount),
		fmt.Sprintf("%d", stats.ValidMetadataCount),
		fmt.Sprintf("%d", stats.InvalidPayloadDropCount),
		fmt.Sprintf("%d", stats.PolicyFilteredCount),
		fmt.Sprintf("%d", stats.PlayableCount),
	}
	if err != nil {
		message, args = appendMusicOperatorErrorFields(message, args, err, "youtube_search", "search_metadata", req.Query)
	}
	switch musicSearchLogSeverity(stats, err) {
	case "error":
		logger.Error(message, args...)
	case "warn":
		logger.Warn(message, args...)
	default:
		logger.Info(message, args...)
	}
}

func classifyMusicSearchOutcome(stats musicSearchStats, err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "search_timeout"
	}
	if err != nil {
		return "search_failure"
	}
	if stats.RawEntryCount > 0 && stats.ValidMetadataCount == 0 && stats.InvalidPayloadDropCount == stats.RawEntryCount {
		return "metadata_contract_failure"
	}
	if stats.ValidMetadataCount > 0 && stats.PlayableCount == 0 {
		return "search_filtered_empty"
	}
	if stats.RawEntryCount == 0 {
		return "search_empty"
	}
	return "search_success"
}

func musicSearchLogSeverity(stats musicSearchStats, err error) string {
	if err != nil {
		return "error"
	}
	if stats.RawEntryCount > 0 && stats.ValidMetadataCount == 0 && stats.InvalidPayloadDropCount == stats.RawEntryCount {
		return "error"
	}
	if stats.ValidMetadataCount > 0 && stats.PlayableCount == 0 {
		return "warn"
	}
	return "info"
}

func musicTrackPolicyErrorMessage(err error) string {
	switch {
	case errors.Is(err, errMusicLiveTrackUnsupported):
		return "라이브 음악은 재생할 수 없습니다."
	default:
		return "노래를 재생할 수 없습니다."
	}
}

func musicMetadataErrorMessage(err error) string {
	if errors.Is(err, youtube.ErrPlaylistURLUnsupported) {
		return "플레이리스트 링크는 아직 지원하지 않습니다. 단일 영상 URL이나 검색어를 입력해 주세요."
	}
	if errors.Is(err, youtube.ErrBotVerificationRequired) {
		return "YouTube에서 자동화된 요청으로 판단해 노래 정보를 차단했습니다. 다른 영상이나 검색어를 시도해 주세요."
	}
	if errors.Is(err, youtube.ErrCountryRestricted) {
		return musicCountryRestrictedMessage
	}
	return "노래 정보를 가져오지 못했습니다."
}

func musicAdmissionErrorMessage(err error) string {
	switch {
	case errors.Is(err, errMusicDiscordTokenUnconfigured):
		return "음악 재생을 사용하려면 MUSIC_DISCORD_TOKEN을 설정해 주세요."
	case errors.Is(err, errMusicDisgoVoiceManagerUnavailable):
		return "음악 재생 봇이 아직 준비 중입니다. 잠시 후 다시 시도해 주세요."
	case errors.Is(err, music.ErrStopInProgress):
		return musicStopInProgressMessage
	case errors.Is(err, music.ErrVoiceChannelConflict):
		return "이미 다른 음성 채널에서 재생 중입니다."
	case errors.Is(err, music.ErrQueueFull):
		return "대기열이 가득 찼습니다."
	default:
		return "대기열에 추가하지 못했습니다."
	}
}

func ensureMusicQueueItemID(queueItemID string) string {
	trimmed := strings.TrimSpace(queueItemID)
	if trimmed != "" {
		return trimmed
	}
	return fmt.Sprintf("bot-%d", musicQueueItemSequence.Add(1))
}

func musicQueryLogKind(query string) string {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return "empty"
	}
	if !strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://") {
		return "search"
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "url"
	}
	path := strings.TrimRight(strings.ToLower(parsed.EscapedPath()), "/")
	values := parsed.Query()
	if path == "/playlist" || (values.Get("list") != "" && values.Get("v") == "" && !isYouTubeSingleVideoLogPath(parsed)) {
		return "youtube_playlist"
	}
	return "youtube_url"
}

func isYouTubeSingleVideoLogPath(parsed *url.URL) bool {
	host := strings.TrimPrefix(strings.ToLower(parsed.Hostname()), "www.")
	path := strings.Trim(strings.ToLower(parsed.EscapedPath()), "/")
	if host == "youtu.be" {
		return path != "" && !strings.Contains(path, "/")
	}
	switch {
	case hasSingleVideoLogPathID(path, "shorts"):
		return true
	case hasSingleVideoLogPathID(path, "live"):
		return true
	case hasSingleVideoLogPathID(path, "embed"):
		id := singleVideoLogPathID(path, "embed")
		return id != "videoseries"
	case hasSingleVideoLogPathID(path, "v"):
		return true
	default:
		return false
	}
}

func hasSingleVideoLogPathID(path, prefix string) bool {
	return singleVideoLogPathID(path, prefix) != ""
}

func singleVideoLogPathID(path, prefix string) string {
	id, ok := strings.CutPrefix(path, prefix+"/")
	if !ok || id == "" || strings.Contains(id, "/") {
		return ""
	}
	return id
}

func musicQueryFingerprint(query string) string {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(trimmed))
	return hex.EncodeToString(sum[:])[:16]
}

func sanitizeMusicCommandErrorForLog(err error, query string) string {
	if err == nil {
		return ""
	}
	return classifyMusicCommandErrorForLog(err)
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
	return b.playMusicTrackWithConnection(ctx, nil, track)
}

func (b *Bot) playMusicTrackWithConnection(ctx context.Context, conn music.VoiceConnection, track music.Track) (err error) {
	streamReq := musicStreamRequestForTrack(ctx, track)
	logger.Info("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q", "music_playback", "prepare_track", "start", track.GuildID, track.VoiceChannelID, track.QueueItemID, musicQueryFingerprint(track.URL))
	args, err := youtube.BuildStreamArgs(streamReq)
	if err != nil {
		message := "event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q"
		args := []interface{}{"music_playback", "build_stream_args", "failure", track.GuildID, track.VoiceChannelID, track.QueueItemID, musicQueryFingerprint(track.URL)}
		message, args = appendMusicOperatorErrorFields(message, args, err, "youtube_stream", "build_stream_args", track.URL, track.Title)
		logger.Warn(message, args...)
		return err
	}
	stream, err := youtube.StartStream(ctx, youtube.StreamCommand{Binary: "yt-dlp", Args: args})
	if err != nil {
		message := "event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q"
		args := []interface{}{"music_playback", "start_stream", "failure", track.GuildID, track.VoiceChannelID, track.QueueItemID, musicQueryFingerprint(track.URL)}
		message, args = appendMusicOperatorErrorFields(message, args, err, "youtube_stream", "start_stream", track.URL, track.Title)
		logger.Warn(message, args...)
		return err
	}
	spool, err := startMusicDownloadSpool(ctx, stream, b.newMusicDownloadSpoolQuota(track.GuildID))
	if err != nil {
		_ = stream.Close()
		message := "event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q"
		args := []interface{}{"music_playback", "start_spool", "failure", track.GuildID, track.VoiceChannelID, track.QueueItemID, musicQueryFingerprint(track.URL)}
		message, args = appendMusicOperatorErrorFields(message, args, err, "music_playback", "start_spool", track.URL, track.Title)
		logger.Warn(message, args...)
		return err
	}
	defer func() {
		if closeErr := spool.Close(); closeErr != nil && !errors.Is(closeErr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("close music download spool: %w", closeErr))
		}
	}()

	prebufferBytes := musicDownloadStartupPrebufferBytes(musicStreamBitrateKbps)
	logger.Info("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q prebuffer_bytes=%q", "music_playback", "download_prebuffer", "start", track.GuildID, track.VoiceChannelID, track.QueueItemID, musicQueryFingerprint(track.URL), fmt.Sprintf("%d", prebufferBytes))
	if err := spool.WaitForBufferedWithin(ctx, prebufferBytes, musicDownloadPrebufferTimeout); err != nil {
		message := "event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q buffered_bytes=%q"
		args := []interface{}{"music_playback", "download_prebuffer", "failure", track.GuildID, track.VoiceChannelID, track.QueueItemID, musicQueryFingerprint(track.URL), fmt.Sprintf("%d", spool.BufferedBytes())}
		message, args = appendMusicOperatorErrorFields(message, args, err, "music_playback", "download_prebuffer", track.URL, track.Title)
		logger.Warn(message, args...)
		return err
	}
	logger.Info("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q buffered_bytes=%q", "music_playback", "download_prebuffer", "success", track.GuildID, track.VoiceChannelID, track.QueueItemID, musicQueryFingerprint(track.URL), fmt.Sprintf("%d", spool.BufferedBytes()))

	opus, err := startMusicOpusTranscode(ctx, musicOpusTranscodeCommand{Input: spool})
	if err != nil {
		message := "event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q"
		args := []interface{}{"music_playback", "start_transcode", "failure", track.GuildID, track.VoiceChannelID, track.QueueItemID, musicQueryFingerprint(track.URL)}
		message, args = appendMusicOperatorErrorFields(message, args, err, "music_playback", "start_transcode", track.URL, track.Title)
		logger.Warn(message, args...)
		return err
	}
	defer func() {
		if closeErr := opus.Close(); closeErr != nil && !errors.Is(closeErr, context.Canceled) {
			err = errors.Join(err, fmt.Errorf("close music opus transcode: %w", closeErr))
		}
	}()

	if conn == nil {
		return b.runMusicPlayback(ctx, musicPlaybackRequest{
			GuildID:        track.GuildID,
			VoiceChannelID: track.VoiceChannelID,
			OggOpus:        opus,
		})
	}
	botConn, ok := conn.(interface{ botVoiceConnection() voiceConnection })
	if !ok {
		return fmt.Errorf("music voice connection adapter is unavailable")
	}
	return sendMusicOggOpus(ctx, botConn.botVoiceConnection(), opus)
}

func musicStreamRequestForTrack(ctx context.Context, track music.Track) youtube.StreamRequest {
	attempt, _ := music.PlaybackAttemptFromContext(ctx)
	return youtube.StreamRequest{URL: track.URL, Bitrate: musicStreamBitrateKbps, SeekMS: attempt.ResumeMS}
}

func musicDownloadStartupPrebufferBytes(bitrateKbps int) int64 {
	if bitrateKbps <= 0 {
		return 0
	}
	return int64(bitrateKbps) * 1000 * int64(musicDownloadStartupRunway/time.Second) / 8
}

func (b *Bot) musicChannelConflictsWithTTSChannel(guildID, selectedChannelID string) (bool, error) {
	if b == nil || (b.getMusicPanelConfigFn == nil && b.db == nil) {
		return false, nil
	}
	config, err := b.getMusicPanelConfig(guildID)
	if err != nil || config == nil || !config.Enabled || config.ChannelID == nil {
		return false, err
	}
	return strings.TrimSpace(*config.ChannelID) != "" && strings.TrimSpace(*config.ChannelID) == strings.TrimSpace(selectedChannelID), nil
}

func (b *Bot) ttsChannelConflictsWithMusicChannel(guildID, selectedChannelID string) (bool, error) {
	config, err := b.getTTSChannelConfig(guildID)
	if err != nil || config == nil || !config.Enabled || config.ChannelID == nil {
		return false, err
	}
	return strings.TrimSpace(*config.ChannelID) != "" && strings.TrimSpace(*config.ChannelID) == strings.TrimSpace(selectedChannelID), nil
}
