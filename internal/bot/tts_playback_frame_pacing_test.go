package bot

import (
	"bytes"
	"context"
	"io"
	"reflect"
	"testing"
	"time"

	"poolbot/internal/tts"
)

type ttsPacingTestClock struct {
	now time.Time
}

func (c *ttsPacingTestClock) Now() time.Time {
	return c.now
}

func (c *ttsPacingTestClock) Wait(_ context.Context, delay time.Duration) error {
	c.now = c.now.Add(delay)
	return nil
}

func setTTSPlaybackPacingClockForTest(t *testing.T, now func() time.Time) {
	t.Helper()
	ttsPlaybackPacingNowMu.Lock()
	previous := ttsPlaybackPacingNow
	ttsPlaybackPacingNow = now
	ttsPlaybackPacingNowMu.Unlock()
	t.Cleanup(func() {
		ttsPlaybackPacingNowMu.Lock()
		ttsPlaybackPacingNow = previous
		ttsPlaybackPacingNowMu.Unlock()
	})
}

func ttsPacingTestAudioPages(firstSequence uint32, count int) []byte {
	var pages []byte
	for i := range count {
		pages = append(pages, buildTestOggPage(1, firstSequence+uint32(i), 0, []byte{3}, []byte{0x10, 0x20, byte(i)})...)
	}
	return pages
}

func TestTTSPlaybackPacesFramesOnAbsoluteSchedule(t *testing.T) {
	const audioFrames = 8
	const sendCost = 5 * time.Millisecond
	ms := func(offsets ...int) []time.Duration {
		durations := make([]time.Duration, 0, len(offsets))
		for _, offset := range offsets {
			durations = append(durations, time.Duration(offset)*time.Millisecond)
		}
		return durations
	}

	paths := []struct {
		name    string
		voice   string
		prepare func(b *Bot, synth *stubTTSSynthClient)
	}{
		{
			name:  "buffered",
			voice: "kr-default",
			prepare: func(b *Bot, _ *stubTTSSynthClient) {
				b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
					return ttsPacingTestAudioPages(0, audioFrames), nil
				}
			},
		},
		{
			name:  "streaming",
			voice: tts.VoiceKeyGTTSKo,
			prepare: func(_ *Bot, synth *stubTTSSynthClient) {
				synth.streamResponseFn = func(context.Context, tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
					stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), ttsPacingTestAudioPages(1, audioFrames)...)
					return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
				}
			},
		},
	}
	schedules := []struct {
		name               string
		stalledFrame       int
		stallCost          time.Duration
		wantSendStartsFrom []time.Duration
	}{
		{
			name:               "steady send cost does not accumulate drift",
			stalledFrame:       -1,
			wantSendStartsFrom: ms(-5, 20, 40, 60, 80, 100, 120, 140, 160, 180, 200, 220, 240),
		},
		{
			name:               "brief stall catches up to the schedule",
			stalledFrame:       3,
			stallCost:          45 * time.Millisecond,
			wantSendStartsFrom: ms(-5, 20, 40, 60, 105, 110, 120, 140, 160, 180, 200, 220, 240),
		},
		{
			name:               "long stall resynchronises without a burst",
			stalledFrame:       3,
			stallCost:          200 * time.Millisecond,
			wantSendStartsFrom: ms(-5, 20, 40, 60, 260, 280, 300, 320, 340, 360, 380, 400, 420),
		},
	}

	for _, path := range paths {
		for _, schedule := range schedules {
			t.Run(path.name+"/"+schedule.name, func(t *testing.T) {
				b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
				b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-1" }
				path.prepare(b, synth)

				clock := &ttsPacingTestClock{now: time.Unix(1_700_000_000, 0)}
				setTTSPlaybackPacingClockForTest(t, clock.Now)
				setTTSPlaybackFrameWaitForTest(t, clock.Wait)
				var sendStarts []time.Time
				conn.sendFrameFn = func(context.Context, []byte) error {
					sendStarts = append(sendStarts, clock.now)
					cost := sendCost
					if len(sendStarts)-1 == schedule.stalledFrame {
						cost = schedule.stallCost
					}
					clock.now = clock.now.Add(cost)
					return nil
				}

				job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-pacing", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: path.voice, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
				if err := b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job); err != nil {
					t.Fatalf("runTTSPlaybackJob returned error: %v", err)
				}

				if want := audioFrames + ttsPlaybackTerminalSilenceFrameCount; len(sendStarts) != want {
					t.Fatalf("expected %d frames, got %d", want, len(sendStarts))
				}
				scheduleStart := sendStarts[0].Add(sendCost)
				gotSendStartsFrom := make([]time.Duration, 0, len(sendStarts))
				for _, sendStart := range sendStarts {
					gotSendStartsFrom = append(gotSendStartsFrom, sendStart.Sub(scheduleStart))
				}
				if !reflect.DeepEqual(gotSendStartsFrom, schedule.wantSendStartsFrom) {
					t.Fatalf("frame send times relative to schedule start:\n got  %v\n want %v", gotSendStartsFrom, schedule.wantSendStartsFrom)
				}
			})
		}
	}
}
