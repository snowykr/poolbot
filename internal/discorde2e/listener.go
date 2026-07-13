package discorde2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"
)

const (
	listenerOnlyMode             = "listener_only"
	listenerOnlyLongGapThreshold = time.Second
	listenerOnlyLongGapLimit     = 32
)

// ListenerArtifact contains metadata-only voice receive timing from a passive listener run.
type ListenerArtifact struct {
	Mode                            string                       `json:"mode"`
	StartedAt                       time.Time                    `json:"started_at"`
	ReadyAt                         time.Time                    `json:"ready_at"`
	StoppedAt                       time.Time                    `json:"stopped_at"`
	SpeakingTransitions             []ListenerSpeakingTransition `json:"speaking_transitions"`
	PacketCount                     int                          `json:"packet_count"`
	MaxConsecutiveArrivalGapMS      int64                        `json:"max_consecutive_arrival_gap_ms"`
	ArrivalGapCountAtLeastOneSecond int                          `json:"arrival_gap_count_at_least_one_second"`
	ArrivalGapsAtLeastOneSecond     []ListenerArrivalGap         `json:"arrival_gaps_at_least_one_second"`
	PacketArrivals                  []ListenerPacketArrival      `json:"packet_arrivals"`
	DroppedPackets                  int                          `json:"dropped_packets"`
}

// ListenerSpeakingTransition captures the listener-local time of a Discord speaking state event.
type ListenerSpeakingTransition struct {
	At       time.Time `json:"at"`
	Speaking bool      `json:"speaking"`
}

// ListenerPacketArrival captures metadata from one received RTP packet without sender identity or audio payload.
type ListenerPacketArrival struct {
	At        time.Time `json:"at"`
	Sequence  uint16    `json:"sequence"`
	Timestamp uint32    `json:"timestamp"`
	SizeBytes int       `json:"size_bytes"`
}

// ListenerArrivalGap captures one bounded consecutive packet-arrival gap at or above one second.
type ListenerArrivalGap struct {
	At    time.Time `json:"at"`
	GapMS int64     `json:"gap_ms"`
}

type listenerPacketMetadata struct {
	sequence  uint16
	timestamp uint32
	sizeBytes int
}

type listenerObservation struct {
	mu                  sync.Mutex
	speakingTransitions []ListenerSpeakingTransition
	packetArrivals      []ListenerPacketArrival
	droppedPackets      int
	packetCount         int
	lastPacketAt        time.Time
	maxArrivalGapMS     int64
	longGapCount        int
	longGaps            []ListenerArrivalGap
}

func (o *listenerObservation) recordSpeaking(speaking bool, at time.Time) {
	if o == nil || at.IsZero() {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.speakingTransitions = append(o.speakingTransitions, ListenerSpeakingTransition{At: at, Speaking: speaking})
}

func (o *listenerObservation) recordPacket(metadata listenerPacketMetadata, at time.Time) {
	if o == nil || at.IsZero() {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.lastPacketAt.IsZero() && at.After(o.lastPacketAt) {
		gap := at.Sub(o.lastPacketAt)
		gapMS := int64(gap / time.Millisecond)
		if gapMS > o.maxArrivalGapMS {
			o.maxArrivalGapMS = gapMS
		}
		if gap >= listenerOnlyLongGapThreshold {
			o.longGapCount++
			if len(o.longGaps) < listenerOnlyLongGapLimit {
				o.longGaps = append(o.longGaps, ListenerArrivalGap{At: at, GapMS: gapMS})
			}
		}
	}
	o.lastPacketAt = at
	o.packetCount++
	o.packetArrivals = append(o.packetArrivals, ListenerPacketArrival{
		At:        at,
		Sequence:  metadata.sequence,
		Timestamp: metadata.timestamp,
		SizeBytes: metadata.sizeBytes,
	})
}

func (o *listenerObservation) recordDrop() {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.droppedPackets++
}

func (o *listenerObservation) apply(artifact *ListenerArtifact) {
	if o == nil || artifact == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	artifact.SpeakingTransitions = append([]ListenerSpeakingTransition(nil), o.speakingTransitions...)
	artifact.PacketCount = o.packetCount
	artifact.MaxConsecutiveArrivalGapMS = o.maxArrivalGapMS
	artifact.ArrivalGapCountAtLeastOneSecond = o.longGapCount
	artifact.ArrivalGapsAtLeastOneSecond = append([]ListenerArrivalGap(nil), o.longGaps...)
	artifact.PacketArrivals = append([]ListenerPacketArrival(nil), o.packetArrivals...)
	artifact.DroppedPackets = o.droppedPackets
}

// RunListenerOnly joins the configured voice channel as a passive secondary listener until the context ends.
func RunListenerOnly(ctx context.Context, cfg *Config) (*ListenerArtifact, error) {
	if cfg == nil {
		return nil, fmt.Errorf("discord listener config is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.ListenerTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.ListenerTimeout)
		defer cancel()
	}

	session, err := newProbeSessionForBackend(cfg.ProbeBackend, cfg.ListenerToken)
	if err != nil {
		return nil, err
	}
	return runListenerOnly(ctx, cfg, session)
}

func runListenerOnly(ctx context.Context, cfg *Config, session probeSession) (artifact *ListenerArtifact, err error) {
	if cfg == nil {
		return nil, fmt.Errorf("discord listener config is nil")
	}
	if session == nil {
		return nil, fmt.Errorf("discord listener session is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	artifact = &ListenerArtifact{Mode: listenerOnlyMode, StartedAt: time.Now()}
	observation := &listenerObservation{}
	defer func() {
		artifact.StoppedAt = time.Now()
		observation.apply(artifact)
	}()

	if err := session.Open(); err != nil {
		return artifact, fmt.Errorf("open listener Discord session: %w", err)
	}
	defer func() { _ = session.Close() }()

	guildID, err := session.VoiceChannelGuildID(cfg.VoiceChannelID)
	if err != nil {
		return artifact, fmt.Errorf("load listener voice channel: %w", err)
	}
	if guildID == "" {
		return artifact, fmt.Errorf("listener voice channel is missing guild id")
	}

	voiceConnection, err := session.JoinVoice(ctx, guildID, cfg.VoiceChannelID, probeVoiceJoinConfig{Mute: true, Deaf: false})
	if err != nil {
		return artifact, fmt.Errorf("join listener voice channel: %w", err)
	}
	defer func() { _ = voiceConnection.Disconnect(context.Background()) }()
	if err := voiceConnection.WaitForOpusRecv(ctx); err != nil {
		return artifact, err
	}

	voiceConnection.AddListenerSpeakingHandler(observation.recordSpeaking)
	receiveDone := make(chan error, 1)
	go func() {
		receiveDone <- voiceConnection.ConsumeListenerMetadata(ctx, observation)
	}()
	artifact.ReadyAt = time.Now()

	select {
	case receiveErr := <-receiveDone:
		if receiveErr != nil {
			return artifact, receiveErr
		}
		if ctx.Err() == nil {
			return artifact, fmt.Errorf("listener packet receiver stopped before capture ended")
		}
	case <-ctx.Done():
		if receiveErr := <-receiveDone; receiveErr != nil {
			return artifact, receiveErr
		}
	}
	return artifact, nil
}

// WriteListenerArtifact renders a metadata-only listener artifact as JSON.
func WriteListenerArtifact(w io.Writer, artifact *ListenerArtifact) error {
	if w == nil {
		return fmt.Errorf("listener artifact writer is nil")
	}
	if artifact == nil {
		return fmt.Errorf("listener artifact is nil")
	}
	return json.NewEncoder(w).Encode(artifact)
}
