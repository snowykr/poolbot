package bot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"poolbot/internal/disgovoice"
	"poolbot/internal/logger"
	"poolbot/internal/music"
)

type musicSessionVoiceConnection struct {
	voiceConnection
}

func (c musicSessionVoiceConnection) botVoiceConnection() voiceConnection {
	return c.voiceConnection
}

const musicVoiceJoinTimeout = 15 * time.Second

type musicSessionVoiceLifecycle struct {
	bot         *Bot
	joinTimeout time.Duration
}

func (l musicSessionVoiceLifecycle) Join(ctx context.Context, guildID, channelID string) (music.VoiceConnection, error) {
	if l.bot == nil {
		return nil, fmt.Errorf("music voice adapter is unavailable")
	}
	adapter := l.bot.musicVoiceAdapter()
	if adapter == nil {
		return nil, fmt.Errorf("music voice adapter is unavailable")
	}
	joinTimeout := l.joinTimeout
	if joinTimeout <= 0 {
		joinTimeout = musicVoiceJoinTimeout
	}
	conn, err := joinMusicVoice(ctx, adapter, guildID, channelID, joinTimeout)
	if err != nil {
		return nil, attributeMusicJoinCleanupLeave(err)
	}
	return musicSessionVoiceConnection{voiceConnection: conn}, nil
}

func attributeMusicJoinCleanupLeave(err error) error {
	var cleanupLeave *disgovoice.JoinCleanupLeaveError
	if !errors.As(err, &cleanupLeave) {
		return err
	}
	return &music.JoinCleanupLeaveError{ChannelID: cleanupLeave.ChannelID, Err: err}
}

var errMusicVoiceJoin = errors.New("music voice join")

func joinMusicVoice(ctx context.Context, adapter voiceAdapter, guildID, channelID string, timeout time.Duration) (voiceConnection, error) {
	joinCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := adapter.Join(joinCtx, guildID, channelID, false, false)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errMusicVoiceJoin, err)
	}
	return conn, nil
}

func (b *Bot) musicPlaybackContext() context.Context {
	if b != nil {
		return b.backgroundContext()
	}
	return context.Background()
}

func (b *Bot) enqueueMusicTrack(ctx context.Context, guildID string, track music.Track) error {
	if b == nil {
		return fmt.Errorf("music session manager is unavailable")
	}
	if b.enqueueMusicTrackFn != nil {
		return b.enqueueMusicTrackFn(ctx, guildID, track)
	}
	manager := b.getMusicSessionManager()
	if manager == nil {
		return fmt.Errorf("music session manager is unavailable")
	}
	return manager.Enqueue(ctx, guildID, track)
}

func (b *Bot) currentMusicTargetVoiceChannelID(guildID string) string {
	if b == nil {
		return ""
	}
	b.musicSessionManagerMux.Lock()
	manager := b.musicSessionManager
	b.musicSessionManagerMux.Unlock()
	if manager == nil {
		return ""
	}
	return manager.CurrentTargetVoiceChannelID(guildID)
}

func (b *Bot) getMusicSessionManager() *music.SessionManager {
	if b == nil {
		return nil
	}
	b.musicSessionManagerMux.Lock()
	defer b.musicSessionManagerMux.Unlock()
	if b.musicSessionManager == nil {
		if b.isVoiceFeatureShutdownStarted() {
			return nil
		}
		options := []music.SessionOption{
			music.WithMaxQueueSize(25),
			music.WithPlaybackTimeoutFunc(b.musicPlaybackTimeoutForTrack),
			music.WithEventCallback(func(event music.SessionEvent) {
				if strings.TrimSpace(event.GuildID) != "" && !b.consumeMusicPanelRefreshSuppression(event.GuildID) {
					b.refreshMusicPanel(event.GuildID)
				}
			}),
			music.WithLogCallback(b.handleMusicSessionLogEvent),
			music.WithRecoverableRetryPolicy(func(guildID, voiceChannelID string) bool {
				return !b.musicVoiceChannelHasOnlyBots(guildID, voiceChannelID)
			}),
			music.WithOwnVoiceChannel(b.musicBotVoiceChannel),
		}
		if b.playMusicTrackFn == nil {
			options = append(options, music.WithVoiceLifecycle(musicSessionVoiceLifecycle{bot: b}, music.TrackPlayerFunc(func(ctx context.Context, conn music.VoiceConnection, track music.Track) error {
				return b.playMusicTrackWithConnection(ctx, conn, track)
			})))
		}
		b.musicSessionManager = music.NewSessionManager(func(ctx context.Context, track music.Track) error {
			return b.playMusicTrack(ctx, track)
		}, options...)
	}
	return b.musicSessionManager
}

func (b *Bot) musicPlaybackTimeoutForTrack(track music.Track) time.Duration {
	grace := 10 * time.Minute
	if b != nil && b.config != nil {
		grace = b.config.MusicPlaybackTimeoutGrace
	}
	duration, ok := music.TrackDuration(track.Duration)
	if !ok {
		return 0
	}
	return duration + grace
}

func (b *Bot) handleMusicSessionLogEvent(event music.SessionLogEvent) {
	logMusicSessionEvent(event)
	if event.Event != "music_session" {
		return
	}
	switch {
	case event.Outcome == "failure" && (event.Action == "play_track" || event.Action == "join"):
		b.notifyMusicPlaybackFailure(event)
	case event.Action == "play_track" && event.Outcome == "success":
		b.discardMusicPlaybackFailureNotifierForEvent(event)
	case event.Reason == music.SessionLogReasonRemovedFromVoiceChannel:
		b.discardMusicPlaybackFailureNotifiersForGuild(event.GuildID)
	}
}

func logMusicSessionEvent(event music.SessionLogEvent) {
	if event.RetryMetadataPresent {
		if event.Error != nil || event.Outcome == "failure" {
			message := "event=%q action=%q outcome=%q reason=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q queue_len=%q history_len=%q clear_queue=%q hidden_pending=%q retry_pending=%q resume_from_ms=%q sent_packets=%q resume_attempt=%q classification=%q"
			args := []interface{}{event.Event, event.Action, event.Outcome, event.Reason, event.GuildID, event.VoiceChannelID, event.QueueItemID, musicQueryFingerprint(event.TrackURL), fmt.Sprintf("%d", event.QueueLen), fmt.Sprintf("%d", event.HistoryLen), fmt.Sprintf("%t", event.ClearQueue), fmt.Sprintf("%t", event.HiddenPending), fmt.Sprintf("%t", event.RetryPending), fmt.Sprintf("%d", event.ResumeFromMS), fmt.Sprintf("%d", event.SentPackets), fmt.Sprintf("%d", event.ResumeAttempt), event.Classification}
			if event.Error != nil {
				message, args = appendMusicOperatorErrorFields(message, args, event.Error, "music_playback", "session_event", event.TrackURL, event.TrackTitle)
			}
			logger.Warn(message, args...)
			return
		}
		logger.Info("event=%q action=%q outcome=%q reason=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q queue_len=%q history_len=%q clear_queue=%q hidden_pending=%q retry_pending=%q resume_from_ms=%q sent_packets=%q resume_attempt=%q classification=%q", event.Event, event.Action, event.Outcome, event.Reason, event.GuildID, event.VoiceChannelID, event.QueueItemID, musicQueryFingerprint(event.TrackURL), fmt.Sprintf("%d", event.QueueLen), fmt.Sprintf("%d", event.HistoryLen), fmt.Sprintf("%t", event.ClearQueue), fmt.Sprintf("%t", event.HiddenPending), fmt.Sprintf("%t", event.RetryPending), fmt.Sprintf("%d", event.ResumeFromMS), fmt.Sprintf("%d", event.SentPackets), fmt.Sprintf("%d", event.ResumeAttempt), event.Classification)
		return
	}
	if event.Error != nil || event.Outcome == "failure" {
		message := "event=%q action=%q outcome=%q reason=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q queue_len=%q history_len=%q clear_queue=%q hidden_pending=%q retry_pending=%q"
		args := []interface{}{event.Event, event.Action, event.Outcome, event.Reason, event.GuildID, event.VoiceChannelID, event.QueueItemID, musicQueryFingerprint(event.TrackURL), fmt.Sprintf("%d", event.QueueLen), fmt.Sprintf("%d", event.HistoryLen), fmt.Sprintf("%t", event.ClearQueue), fmt.Sprintf("%t", event.HiddenPending), fmt.Sprintf("%t", event.RetryPending)}
		if event.Error != nil {
			message, args = appendMusicOperatorErrorFields(message, args, event.Error, "music_playback", "session_event", event.TrackURL, event.TrackTitle)
		}
		logger.Warn(message, args...)
		return
	}
	logger.Info("event=%q action=%q outcome=%q reason=%q guild_id=%q voice_channel_id=%q queue_item_id=%q track_url_fingerprint=%q queue_len=%q history_len=%q clear_queue=%q hidden_pending=%q retry_pending=%q", event.Event, event.Action, event.Outcome, event.Reason, event.GuildID, event.VoiceChannelID, event.QueueItemID, musicQueryFingerprint(event.TrackURL), fmt.Sprintf("%d", event.QueueLen), fmt.Sprintf("%d", event.HistoryLen), fmt.Sprintf("%t", event.ClearQueue), fmt.Sprintf("%t", event.HiddenPending), fmt.Sprintf("%t", event.RetryPending))
}
