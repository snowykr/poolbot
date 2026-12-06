package disgovoice

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"

	"poolbot/internal/logger"
)

// ConnectionOwner names the PoolBot feature whose audio a manager's connections carry.
type ConnectionOwner string

const (
	// ConnectionOwnerMusic marks connections that carry music playback.
	ConnectionOwnerMusic ConnectionOwner = "music"
	// ConnectionOwnerTTS marks connections that carry TTS playback.
	ConnectionOwnerTTS ConnectionOwner = "tts"
)

func (o ConnectionOwner) transportLogEvent() string {
	if o == ConnectionOwnerTTS {
		return "tts_voice_transport"
	}
	return "music_voice_transport"
}

type transportConnection struct {
	conn      disgovoice.Conn
	owner     ConnectionOwner
	guildID   string
	channelID string
	closedCh  chan struct{}

	closeOnce                  sync.Once
	stateMu                    sync.Mutex
	speaking                   bool
	speakingMediaKeyGeneration uint64

	speakingSignaledAt     time.Time
	speakingStoppedAt      time.Time
	firstTransportEgressAt time.Time
	lastTransportEgressAt  time.Time
	forgetGatewayTarget    func()
}

func newTransportConnection(conn disgovoice.Conn, guildID, channelID string, forgetGatewayTarget ...func()) *transportConnection {
	var forget func()
	if len(forgetGatewayTarget) > 0 {
		forget = forgetGatewayTarget[0]
	}
	return &transportConnection{
		conn:                conn,
		guildID:             strings.TrimSpace(guildID),
		channelID:           strings.TrimSpace(channelID),
		closedCh:            make(chan struct{}),
		forgetGatewayTarget: forget,
	}
}

func (c *transportConnection) GuildID() string {
	if c == nil {
		return ""
	}
	return c.guildID
}

func (c *transportConnection) ChannelID() string {
	if c == nil {
		return ""
	}
	return c.channelID
}

func (c *transportConnection) Speaking(state bool) error {
	if c == nil || c.conn == nil {
		return ErrNilConnection
	}
	select {
	case <-c.closedCh:
		return ErrVoiceTransportNotReady
	default:
	}
	flags := disgovoice.SpeakingFlagNone
	if state {
		flags = disgovoice.SpeakingFlagMicrophone
	}
	mediaKey := currentMediaKeyGeneration(c.conn.UDP())
	ctx, cancel := context.WithTimeout(context.Background(), defaultSpeakingTimeout)
	defer cancel()
	if err := c.conn.SetSpeaking(ctx, flags); err != nil {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q speaking=%q error_class=%q error_detail=%q error_fingerprint=%q", c.owner.transportLogEvent(), "set_speaking", "failure", c.guildID, c.channelID, fmt.Sprintf("%t", state), voiceTransportSpeakingErrorClass(err), voiceTransportSafeErrorDetail(err), voiceTransportErrorFingerprint(err))
		return err
	}
	c.stateMu.Lock()
	if state {
		c.recordSpeakingSignalLocked(time.Now())
	} else {
		c.speakingStoppedAt = time.Now()
	}
	c.speaking = state
	c.speakingMediaKeyGeneration = mediaKey.sequence
	c.stateMu.Unlock()
	return nil
}

func (c *transportConnection) SendOpusFrame(ctx context.Context, frame []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c == nil || c.conn == nil {
		return ErrNilConnection
	}
	if len(frame) == 0 {
		return nil
	}
	select {
	case <-c.closedCh:
		return wrapRecoverableVoiceTransportError("closed_transport", ErrVoiceTransportNotReady)
	default:
	}
	udp := c.conn.UDP()
	mediaKey := currentMediaKeyGeneration(udp)
	if mediaKey.installed {
		if err := c.ensureSpeaking(ctx, mediaKey); err != nil {
			return err
		}
	}
	if udp == nil {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q reason=%q", c.owner.transportLogEvent(), "send_opus", "failure", c.guildID, c.channelID, "udp_unavailable")
		return wrapRecoverableVoiceTransportError("udp_unavailable", ErrVoiceTransportNotReady)
	}
	written, err := mediaKey.write(udp, append([]byte(nil), frame...))
	if err != nil {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q error_class=%q error_detail=%q error_fingerprint=%q", c.owner.transportLogEvent(), "send_opus", "failure", c.guildID, c.channelID, voiceTransportWriteErrorClass(err), voiceTransportSafeErrorDetail(err), voiceTransportErrorFingerprint(err))
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return wrapRecoverableVoiceTransportError("udp_write", err)
	}
	if written != len(frame) {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q voice_channel_id=%q reason=%q written=%q expected=%q", c.owner.transportLogEvent(), "send_opus", "failure", c.guildID, c.channelID, "short_write", fmt.Sprintf("%d", written), fmt.Sprintf("%d", len(frame)))
		return wrapRecoverableVoiceTransportError("short_write", io.ErrShortWrite)
	}
	c.recordTransportEgress(time.Now())
	return nil
}

func voiceTransportWriteErrorClass(err error) string {
	return voiceTransportErrorClass(err, "udp_write")
}

func voiceTransportSpeakingErrorClass(err error) string {
	return voiceTransportErrorClass(err, "speaking")
}

func voiceTransportErrorClass(err error, fallback string) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "context_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "context_deadline_exceeded"
	default:
		return fallback
	}
}

var (
	voiceTransportLogURLPattern                 = regexp.MustCompile(`(?i)\bhttps?://[^\s"']+`)
	voiceTransportLogPathPattern                = regexp.MustCompile(`(^|[\s=:])(/(?:dev|etc|home|mnt|opt|proc|run|srv|tmp|usr|var)/[^\s"'\]\)>,]+)`)
	voiceTransportLogAuthChallengeHeaderPattern = regexp.MustCompile(`(?i)\b((?:proxy-)?(?:authorization|authenticate)|www-authenticate)\s*:\s*(?:aws4-hmac-sha256|digest|mac|negotiate|ntlm|oauth)\s+[^;]+;?`)
	voiceTransportLogAuthChallengeTokenPattern  = regexp.MustCompile(`(?i)\b((?:proxy-)?authenticate|www-authenticate)\s*:\s*(?:(?:bearer|basic)\s+)?[^\s;]+`)
	voiceTransportLogAuthTokenHeaderPattern     = regexp.MustCompile(`(?i)\b((?:proxy-)?authorization)\s*:\s*(?:(?:bearer|basic)\s+)?[^\s;]+`)
	voiceTransportLogAuthChallengeKVPattern     = regexp.MustCompile(`(?i)\b(auth|(?:proxy-)?(?:authorization|authenticate)|www-authenticate)\s*=?\s*(?:aws4-hmac-sha256|digest|mac|negotiate|ntlm|oauth)\s+[^;]+;?`)
	voiceTransportLogAuthSchemeKVPattern        = regexp.MustCompile(`(?i)\b(auth|(?:proxy-)?(?:authorization|authenticate)|www-authenticate)=(?:basic|bearer)\s+[^\s,;]+`)
	voiceTransportLogAuthKVPattern              = regexp.MustCompile(`(?i)\b(auth|(?:proxy-)?(?:authorization|authenticate)|www-authenticate)=[^\s&,;)\]}]+`)
	voiceTransportLogCookieHeaderPattern        = regexp.MustCompile(
		`(?i)\b(cookie)\s*:\s*[^=\s;]+=[^\s;]+(?:;\s*[^=\s;]+=[^\s;]+)*`,
	)
	voiceTransportLogSimpleHeaderPattern = regexp.MustCompile(`(?i)\b(cookie)\s*:\s*[^\s,;)\]}]+`)
	voiceTransportLogSecretKVPattern     = regexp.MustCompile(`(?i)\b(access[_-]?token|api[_-]?key|cookie|password|proxy|refresh[_-]?token|secret|token)\s*=\s*(?:(?:bearer|basic)\s+)?[^\s&;]+`)
	voiceTransportLogSecretColonPattern  = regexp.MustCompile(`(?i)\b(access[_-]?token|api[_-]?key|auth|password|proxy|refresh[_-]?token|secret|token)\s*:\s*(?:(?:bearer|basic)\s+)?[^\s;]+`)
	voiceTransportLogURLUserinfoPattern  = regexp.MustCompile(
		`(?i)\b([a-z][a-z0-9+.-]*://)[^\s/@]+(?::[^\s/@]+)?@([^\s"']+)`,
	)
	voiceTransportLogProxyCredsPattern = regexp.MustCompile(`(?i)\b[[:alnum:]_.%+-]+@proxy[[:alnum:].:-]*`)
)

func voiceTransportSafeErrorDetail(err error) string {
	if err == nil {
		return ""
	}
	detail := strings.Join(strings.Fields(strings.TrimSpace(err.Error())), " ")
	if detail == "" {
		return ""
	}
	detail = voiceTransportLogURLPattern.ReplaceAllString(detail, "http://<redacted_url>")
	detail = voiceTransportLogPathPattern.ReplaceAllString(detail, "$1<path>")
	detail = voiceTransportLogAuthChallengeHeaderPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = voiceTransportLogAuthChallengeTokenPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = voiceTransportLogAuthTokenHeaderPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = voiceTransportLogAuthChallengeKVPattern.ReplaceAllString(detail, "$1=<redacted>")
	detail = voiceTransportLogAuthSchemeKVPattern.ReplaceAllString(detail, "$1=<redacted>")
	detail = voiceTransportLogAuthKVPattern.ReplaceAllString(detail, "$1=<redacted>")
	detail = voiceTransportLogCookieHeaderPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = voiceTransportLogSimpleHeaderPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = voiceTransportLogSecretKVPattern.ReplaceAllString(detail, "$1=<redacted>")
	detail = voiceTransportLogSecretColonPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = voiceTransportLogURLUserinfoPattern.ReplaceAllString(detail, "$1<redacted>@$2")
	detail = voiceTransportLogProxyCredsPattern.ReplaceAllString(detail, "<redacted>@proxy")
	return voiceTransportRedactCredentialWords(detail)
}

func voiceTransportErrorFingerprint(err error) string {
	if err == nil {
		return ""
	}
	raw := strings.TrimSpace(err.Error())
	if raw == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(raw))
	return "sha256:" + hex.EncodeToString(sum[:])[:16]
}

func (c *transportConnection) Disconnect() (err error) {
	if c == nil || c.conn == nil {
		return ErrNilConnection
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = recoveredVoiceManagerPanicError("disconnect")
		}
	}()
	c.closeOnce.Do(func() {
		defer c.forgetTrackedGatewayTarget()
		close(c.closedCh)
		ctx, cancel := context.WithTimeout(context.Background(), defaultSpeakingTimeout)
		defer cancel()
		if c.isSpeaking() {
			_ = c.conn.SetSpeaking(ctx, disgovoice.SpeakingFlagNone)
		}
		c.conn.Close(ctx)
	})
	return nil
}

func (c *transportConnection) forgetTrackedGatewayTarget() {
	if c == nil || c.forgetGatewayTarget == nil {
		return
	}
	c.forgetGatewayTarget()
}
