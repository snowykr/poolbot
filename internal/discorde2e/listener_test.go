package discorde2e

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRunListenerOnlyRecordsTimingMetadataWhenContextEnds(t *testing.T) {
	// Given a listener session whose receiver reports a speaking transition and an RTP packet.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	connection := newListenerTestVoiceConnection()
	session := &listenerTestSession{connection: connection}
	packetAt := time.Date(2026, time.July, 12, 1, 2, 3, 0, time.UTC)
	resultCh := make(chan listenerTestRunResult, 1)
	go func() {
		artifact, err := runListenerOnly(ctx, &Config{VoiceChannelID: "voice-channel"}, session)
		resultCh <- listenerTestRunResult{artifact: artifact, err: err}
	}()
	<-connection.metadataStarted

	// When the listener observes metadata and the operator stops the capture.
	connection.emitSpeaking(true, packetAt)
	connection.emitPacket(listenerPacketMetadata{sequence: 7, timestamp: 960, sizeBytes: 42}, packetAt)
	<-connection.packetProcessed
	cancel()

	// Then it disconnects cleanly and returns only timing metadata.
	result := <-resultCh
	if result.err != nil {
		t.Fatalf("runListenerOnly returned error: %v", result.err)
	}
	if result.artifact == nil {
		t.Fatal("expected listener artifact")
	}
	if !session.opened || !session.closed || session.voiceGuildCalls != 1 || session.textGuildCalls != 0 || session.sendCalls != 0 || session.waitForUserIDCalls != 0 {
		t.Fatalf("unexpected passive listener session calls: %+v", session)
	}
	if connection.joinConfig != (probeVoiceJoinConfig{Mute: true, Deaf: false}) || connection.disconnectCalls != 1 || connection.waitForRecvCalls != 1 {
		t.Fatalf("unexpected listener voice lifecycle: %+v", connection)
	}
	if len(result.artifact.SpeakingTransitions) != 1 || result.artifact.SpeakingTransitions[0].At != packetAt || !result.artifact.SpeakingTransitions[0].Speaking {
		t.Fatalf("unexpected speaking transitions: %+v", result.artifact.SpeakingTransitions)
	}
	if len(result.artifact.PacketArrivals) != 1 {
		t.Fatalf("expected one packet arrival, got %+v", result.artifact.PacketArrivals)
	}
	packet := result.artifact.PacketArrivals[0]
	if packet.At != packetAt || packet.Sequence != 7 || packet.Timestamp != 960 || packet.SizeBytes != 42 {
		t.Fatalf("unexpected packet metadata: %+v", packet)
	}

	var output bytes.Buffer
	if err := WriteListenerArtifact(&output, result.artifact); err != nil {
		t.Fatalf("WriteListenerArtifact returned error: %v", err)
	}
	for _, forbidden := range []string{"voice-channel", "listener-test-token", "sender-test-token", "user-", "ssrc", "opus"} {
		if strings.Contains(output.String(), forbidden) {
			t.Fatalf("listener artifact leaked forbidden value %q: %s", forbidden, output.String())
		}
	}
}

func TestListenerObservationSummarizesConsecutiveArrivalGapsAtThreshold(t *testing.T) {
	observation := &listenerObservation{}
	start := time.Date(2026, time.July, 12, 1, 2, 3, 0, time.UTC)

	for _, at := range []time.Time{
		start,
		start.Add(999 * time.Millisecond),
		start.Add(1999 * time.Millisecond),
		start.Add(3499 * time.Millisecond),
	} {
		observation.recordPacket(listenerPacketMetadata{}, at)
	}

	artifact := &ListenerArtifact{}
	observation.apply(artifact)
	if artifact.PacketCount != 4 || artifact.MaxConsecutiveArrivalGapMS != 1500 || artifact.ArrivalGapCountAtLeastOneSecond != 2 {
		t.Fatalf("unexpected listener timing summary: %+v", artifact)
	}
	if len(artifact.ArrivalGapsAtLeastOneSecond) != 2 || artifact.ArrivalGapsAtLeastOneSecond[0].GapMS != 1000 || artifact.ArrivalGapsAtLeastOneSecond[1].GapMS != 1500 {
		t.Fatalf("unexpected threshold gap list: %+v", artifact.ArrivalGapsAtLeastOneSecond)
	}
}

func TestListenerObservationBoundsConsecutiveArrivalGapList(t *testing.T) {
	observation := &listenerObservation{}
	start := time.Date(2026, time.July, 12, 1, 2, 3, 0, time.UTC)

	for index := 0; index < listenerOnlyLongGapLimit+2; index++ {
		observation.recordPacket(listenerPacketMetadata{}, start.Add(time.Duration(index)*time.Second))
	}

	artifact := &ListenerArtifact{}
	observation.apply(artifact)
	if artifact.ArrivalGapCountAtLeastOneSecond != listenerOnlyLongGapLimit+1 || len(artifact.ArrivalGapsAtLeastOneSecond) != listenerOnlyLongGapLimit {
		t.Fatalf("expected bounded gap list with complete count, got count=%d list=%d", artifact.ArrivalGapCountAtLeastOneSecond, len(artifact.ArrivalGapsAtLeastOneSecond))
	}
}

type listenerTestRunResult struct {
	artifact *ListenerArtifact
	err      error
}

type listenerTestSession struct {
	connection         *listenerTestVoiceConnection
	opened             bool
	closed             bool
	voiceGuildCalls    int
	textGuildCalls     int
	sendCalls          int
	waitForUserIDCalls int
}

func (s *listenerTestSession) Open() error {
	s.opened = true
	return nil
}

func (s *listenerTestSession) Close() error {
	s.closed = true
	return nil
}

func (s *listenerTestSession) WaitForUserID(context.Context) (string, error) {
	s.waitForUserIDCalls++
	return "user-1", nil
}

func (s *listenerTestSession) VoiceChannelGuildID(string) (string, error) {
	s.voiceGuildCalls++
	return "guild-1", nil
}

func (s *listenerTestSession) TextChannelGuildID(string) (string, error) {
	s.textGuildCalls++
	return "guild-1", nil
}

func (s *listenerTestSession) SendMessage(string, string) (string, error) {
	s.sendCalls++
	return "message-1", nil
}

func (s *listenerTestSession) JoinVoice(_ context.Context, _ string, _ string, cfg probeVoiceJoinConfig) (probeVoiceConnection, error) {
	s.connection.mu.Lock()
	s.connection.joinConfig = cfg
	s.connection.mu.Unlock()
	return s.connection, nil
}

type listenerTestVoiceConnection struct {
	mu               sync.Mutex
	joinConfig       probeVoiceJoinConfig
	disconnectCalls  int
	waitForRecvCalls int
	speakingHandler  func(bool, time.Time)
	packets          chan listenerTestPacket
	metadataStarted  chan struct{}
	packetProcessed  chan struct{}
}

type listenerTestPacket struct {
	metadata listenerPacketMetadata
	at       time.Time
}

func newListenerTestVoiceConnection() *listenerTestVoiceConnection {
	return &listenerTestVoiceConnection{
		packets:         make(chan listenerTestPacket, 1),
		metadataStarted: make(chan struct{}),
		packetProcessed: make(chan struct{}, 1),
	}
}

func (c *listenerTestVoiceConnection) Disconnect(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.disconnectCalls++
	return nil
}

func (c *listenerTestVoiceConnection) WaitForOpusRecv(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.waitForRecvCalls++
	return nil
}

func (c *listenerTestVoiceConnection) AddSpeakingHandler(func(string, uint32, bool)) {}

func (c *listenerTestVoiceConnection) ConsumeOpusPackets(context.Context, *observation) error {
	return nil
}

func (c *listenerTestVoiceConnection) AddListenerSpeakingHandler(handler func(bool, time.Time)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.speakingHandler = handler
}

func (c *listenerTestVoiceConnection) ConsumeListenerMetadata(ctx context.Context, observation *listenerObservation) error {
	close(c.metadataStarted)
	for {
		select {
		case <-ctx.Done():
			return nil
		case packet := <-c.packets:
			observation.recordPacket(packet.metadata, packet.at)
			c.packetProcessed <- struct{}{}
		}
	}
}

func (c *listenerTestVoiceConnection) emitSpeaking(speaking bool, at time.Time) {
	c.mu.Lock()
	handler := c.speakingHandler
	c.mu.Unlock()
	if handler != nil {
		handler(speaking, at)
	}
}

func (c *listenerTestVoiceConnection) emitPacket(metadata listenerPacketMetadata, at time.Time) {
	c.packets <- listenerTestPacket{metadata: metadata, at: at}
}
