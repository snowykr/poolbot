# Opus Encoding Strategy for PoolBot TTS

## Problem Statement

Discord requires Opus-encoded audio at 48kHz, but we receive PCM at 24kHz from ElevenLabs.

## Technical Requirements

| Requirement | Current | Target |
|-------------|---------|--------|
| Format | PCM 16-bit | Opus encoded |
| Sample Rate | 24kHz | 48kHz |
| Channels | Mono | Mono |
| Frame Size | Variable | 20ms (960 samples @ 48kHz) |
| Bitrate | N/A | 64-128 kbps |

## Solution Options

### Option 1: gopus (CGO) ⭐ RECOMMENDED

**Library**: `github.com/layeh/gopus`

**Pros**:
- ✅ Battle-tested and widely used
- ✅ Official Opus library bindings
- ✅ Best audio quality
- ✅ Lowest latency
- ✅ Well-documented

**Cons**:
- ❌ Requires CGO (not Pure Go)
- ❌ Needs libopus system dependency
- ❌ Cross-compilation complexity

**Implementation Complexity**: ⭐⭐⭐ Medium

**Dependencies**:
```bash
# Alpine Linux (Docker)
apk add opus-dev

# Ubuntu/Debian
apt-get install libopus-dev

# macOS
brew install opus
```

**Code Example**:
```go
import "github.com/layeh/gopus"

// Create encoder
encoder, err := gopus.NewEncoder(48000, 1, gopus.Audio)

// Encode PCM to Opus
opus, err := encoder.Encode(pcm, frameSize, maxDataBytes)
```

---

### Option 2: ffmpeg (External Process)

**Approach**: Shell out to ffmpeg for conversion

**Pros**:
- ✅ No CGO required (Pure Go wrapper)
- ✅ Extremely flexible
- ✅ Can handle any format conversion

**Cons**:
- ❌ Requires ffmpeg binary (external dependency)
- ❌ Process spawn overhead (~50-100ms per conversion)
- ❌ Higher CPU usage
- ❌ Harder to debug
- ❌ Not suitable for real-time streaming

**Implementation Complexity**: ⭐⭐⭐⭐ High

**Code Example**:
```go
cmd := exec.Command("ffmpeg",
    "-f", "s16le",           // Input format: signed 16-bit little-endian
    "-ar", "24000",          // Input sample rate
    "-ac", "1",              // Input channels: mono
    "-i", "pipe:0",          // Read from stdin
    "-f", "opus",            // Output format
    "-ar", "48000",          // Output sample rate
    "-ac", "1",              // Output channels
    "pipe:1",                // Write to stdout
)
```

---

### Option 3: DCA Format (Discord Custom Audio)

**Library**: `github.com/bwmarrin/dca`

**Pros**:
- ✅ Designed specifically for Discord
- ✅ Metadata support
- ✅ Streaming support

**Cons**:
- ❌ Still requires Opus encoding (back to Option 1 or 2)
- ❌ Adds another layer of complexity
- ❌ Not solving the root problem

**Note**: DCA is a container format for Opus. We still need to encode PCM → Opus first.

---

### Option 4: Pre-encode on Server

**Approach**: Ask ElevenLabs for Opus output directly

**Investigation Needed**:
- Check if ElevenLabs supports Opus output format
- Check API documentation for `output_format` options

**Current Known Formats**:
- `mp3_44100_*` - MP3 various bitrates
- `pcm_*` - PCM various sample rates (what we use now)
- `ulaw_8000` - μ-law 8kHz
- Need to check: `opus_*` ?

**Pros** (if available):
- ✅ No encoding needed
- ✅ Pure Go
- ✅ Lowest complexity

**Cons**:
- ❌ May not be supported by ElevenLabs
- ❌ Less control over encoding parameters

---

## Recommended Solution: Hybrid Approach

### Phase 1: Immediate Solution (gopus)

**Timeline**: 1-2 days

Use `gopus` for reliable, production-ready implementation:

1. Add `libopus` to Docker image
2. Implement PCM resampling (24kHz → 48kHz)
3. Implement Opus encoding with gopus
4. Test audio quality

**Acceptance Criteria**:
- Audio plays correctly in Discord
- Latency < 200ms end-to-end
- No audio artifacts

### Phase 2: Optimization (Check ElevenLabs Opus Support)

**Timeline**: 1 day

Investigate if ElevenLabs supports Opus output:

```bash
# Test API
curl -X GET "https://api.elevenlabs.io/v1/voices" \
  -H "xi-api-key: $ELEVENLABS_API_KEY"
```

If Opus is supported:
- Switch to direct Opus output
- Remove gopus dependency
- Simplify architecture

### Phase 3: Fallback Strategy

**Timeline**: Ongoing

Maintain both implementations:
- Primary: ElevenLabs Opus (if supported)
- Fallback: gopus encoding (if Opus not supported)

---

## Implementation Plan

### Step 1: Add Dependencies

**go.mod**:
```go
require (
    github.com/layeh/gopus v0.0.0-20210501142526-1ee02d434e32
)
```

**Dockerfile**:
```dockerfile
FROM golang:1.25.3-alpine AS builder

# Install build dependencies including opus
RUN apk add --no-cache \
    git \
    opus-dev \
    gcc \
    musl-dev

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=1 go build -o poolbot ./cmd/poolbot

# Runtime stage
FROM alpine:latest

RUN apk add --no-cache \
    opus \
    ca-certificates

COPY --from=builder /app/poolbot /usr/local/bin/

ENTRYPOINT ["poolbot"]
```

### Step 2: Implement PCM Resampling

**Location**: `internal/tts/audio.go` (new file)

```go
package tts

// Resample24To48 upsamples PCM from 24kHz to 48kHz using linear interpolation
func Resample24To48(input []byte) []byte {
    // Input: 24kHz, 16-bit mono
    // Output: 48kHz, 16-bit mono

    samplesIn := len(input) / 2
    samplesOut := samplesIn * 2
    output := make([]byte, samplesOut*2)

    // Simple 2x upsampling with linear interpolation
    for i := 0; i < samplesIn-1; i++ {
        // Read 16-bit sample
        s1 := int16(binary.LittleEndian.Uint16(input[i*2:]))
        s2 := int16(binary.LittleEndian.Uint16(input[(i+1)*2:]))

        // Output original sample
        binary.LittleEndian.PutUint16(output[i*4:], uint16(s1))

        // Output interpolated sample
        interpolated := (int32(s1) + int32(s2)) / 2
        binary.LittleEndian.PutUint16(output[i*4+2:], uint16(interpolated))
    }

    return output
}
```

### Step 3: Implement Opus Encoding

**Location**: `internal/tts/opus.go` (new file)

```go
package tts

import (
    "fmt"
    "github.com/layeh/gopus"
)

const (
    SampleRate    = 48000
    Channels      = 1
    FrameSize     = 960  // 20ms at 48kHz
    MaxPacketSize = 4000
)

type OpusEncoder struct {
    encoder *gopus.Encoder
}

func NewOpusEncoder() (*OpusEncoder, error) {
    encoder, err := gopus.NewEncoder(SampleRate, Channels, gopus.Audio)
    if err != nil {
        return nil, fmt.Errorf("failed to create opus encoder: %w", err)
    }

    // Set encoding parameters
    encoder.SetBitrate(64000)              // 64 kbps for voice
    encoder.SetComplexity(10)              // Max quality
    encoder.SetVbr(true)                   // Variable bitrate
    encoder.SetApplication(gopus.Audio)    // Optimize for audio

    return &OpusEncoder{encoder: encoder}, nil
}

func (e *OpusEncoder) Encode(pcm []int16) ([][]byte, error) {
    var opusFrames [][]byte

    // Process in 20ms frames (960 samples @ 48kHz)
    for i := 0; i < len(pcm); i += FrameSize {
        end := i + FrameSize
        if end > len(pcm) {
            // Pad last frame with silence
            frame := make([]int16, FrameSize)
            copy(frame, pcm[i:])
            pcm = frame
            end = FrameSize
            i = 0
        }

        frame := pcm[i:end]
        opus := make([]byte, MaxPacketSize)

        n, err := e.encoder.Encode(frame, opus)
        if err != nil {
            return nil, fmt.Errorf("failed to encode frame: %w", err)
        }

        opusFrames = append(opusFrames, opus[:n])
    }

    return opusFrames, nil
}
```

### Step 4: Update Service

**Location**: `internal/tts/service.go`

Replace `streamToDiscord` with proper implementation.

### Step 5: Testing Checklist

- [ ] Build succeeds with CGO enabled
- [ ] Docker image includes libopus
- [ ] Audio plays in Discord voice channel
- [ ] No distortion or artifacts
- [ ] Latency acceptable (< 200ms)
- [ ] Memory usage acceptable
- [ ] CPU usage acceptable
- [ ] Error handling works

---

## Risk Analysis

| Risk | Probability | Impact | Mitigation |
|------|-------------|--------|------------|
| CGO build issues | Medium | High | Document build process, use Docker |
| Audio quality issues | Low | High | Test with various text inputs |
| Performance degradation | Medium | Medium | Profile and optimize |
| Cross-platform issues | High | Medium | Use Docker for consistent environment |

---

## Success Metrics

- ✅ Audio plays correctly in Discord
- ✅ < 200ms end-to-end latency
- ✅ No audio artifacts or distortion
- ✅ CPU usage < 10% during TTS
- ✅ Memory usage < 50MB additional
- ✅ Build time < 5 minutes

---

## Alternative: Quick Investigation

Before implementing gopus, quickly check if ElevenLabs supports Opus:

```bash
# Test different output formats
curl -X GET "https://api.elevenlabs.io/v1/models" \
  -H "xi-api-key: $ELEVENLABS_API_KEY" | jq '.[] | .output_formats'
```

If Opus is supported, we can skip all encoding complexity!
