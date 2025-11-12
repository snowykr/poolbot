# Discord Voice Encryption Mode Issue - Root Cause Analysis

## Executive Summary

**Status**: CRITICAL - Voice functionality is completely broken due to Discord API incompatibility

**Root Cause**: discordgo v0.29.0 uses deprecated encryption mode that Discord no longer supports (as of Nov 18, 2024)

**Impact**: 100% failure rate on all voice connections - TTS functionality is non-operational

**Resolution Status**: ❌ **NOT RESOLVED** - Waiting for official fix from discordgo

---

## 1. Root Cause Analysis

### 1.1 The Problem

**Error Log**:
```
websocket: close 4016: Unknown encryption mode.
```

**Discord Error Code 4016**: "Unknown Encryption Mode" - The encryption mode sent by the client is not recognized by Discord's voice servers.

### 1.2 Technical Deep Dive

#### What discordgo v0.29.0 Does

```go
// discordgo v0.29.0 hardcodes deprecated encryption mode
mode: "xsalsa20_poly1305"  // ❌ DEPRECATED - No longer supported by Discord
```

#### What Discord Now Requires (as of Nov 18, 2024)

Discord voice servers now ONLY accept these modern encryption modes:
- `aead_xchacha20_poly1305_rtpsize` ✅ **REQUIRED** (all clients must support)
- `aead_aes256_gcm_rtpsize` ✅ **PREFERRED** (if available)
- `xsalsa20_poly1305_lite_rtpsize` ⚠️ **DEPRECATED** (transitional, will be removed)

**Deprecated modes (no longer accepted)**:
- ❌ `xsalsa20_poly1305` (what our bot currently uses)
- ❌ `xsalsa20_poly1305_suffix`
- ❌ `xsalsa20_poly1305_lite`
- ❌ `aead_aes256_gcm` (non-rtpsize variant)

### 1.3 Timeline

| Date | Event |
|------|-------|
| May 24, 2024 | discordgo v0.29.0 released (last stable version) |
| Nov 18, 2024 | Discord deprecates old encryption modes |
| Jan 18, 2025 | PR #1593 opened to address encryption mode support |
| Sep 13, 2025 | Issue #1657 reported (same error we're experiencing) |
| **Nov 12, 2025** | **Our bot encounters this issue** |

### 1.4 Why This Happens

1. **discordgo v0.29.0 voice handshake**:
   ```
   Bot → Discord: "I want to use xsalsa20_poly1305"
   Discord → Bot: ❌ "4016: Unknown encryption mode" (disconnects)
   ```

2. **discordgo attempts reconnection** (infinite loop):
   - Tries to reconnect automatically
   - Uses same deprecated encryption mode
   - Fails again with 4016
   - Bot leaves and rejoins voice channel repeatedly

3. **Voice connection never reaches Ready state**:
   - Our `waitForReady()` times out after 5 seconds
   - Command shows error to user
   - TTS functionality is completely broken

---

## 2. Current Status & Limitations

### 2.1 Library Incompatibility

**discordgo는 Discord가 요구하는 최신 암호화 모드(`aead_aes256_gcm_rtpsize`, `aead_xchacha20_poly1305_rtpsize`)를 지원하지 않아 음성 기능이 작동하지 않거나 불안정한 상태입니다.**

**이 문제는 아직 해결되지 않았습니다.**

### 2.2 Attempted Solutions

#### PR #1593 (Voice Overhaul) - ⚠️ INCOMPLETE

**Status**: Open PR since January 2025, not yet merged

**What it attempts to fix**:
- Adds support for `aead_xchacha20_poly1305_rtpsize`
- Adds support for `aead_aes256_gcm_rtpsize`
- Updates to Voice Gateway v8
- Adds context-based connection management

**Why we cannot use it**:
- ❌ **Not fully resolved** - Still has unresolved issues
- ❌ **Not officially merged** - Using unofficial forks is risky
- ❌ **Breaking API changes** - Would require significant refactoring
- ❌ **Unresolved review comments** - PR author acknowledged incomplete work
- ❌ **Stability concerns** - Not production-ready

**Community feedback**:
- Some users report it works for basic use cases
- However, the PR author confirmed there are remaining issues to address
- No timeline for completion or merge

### 2.3 Other Attempted Solutions

#### Option: Use Different Discord Library
- **arikawa** - Would require complete rewrite of bot
- **disgord** - Unmaintained, same issues
- Other Go libraries have similar problems

**Verdict**: Not viable - too much work for uncertain outcome

#### Option: Implement Voice Protocol Ourselves
- Discord voice protocol is extremely complex
- Requires deep expertise in WebRTC, encryption, and audio streaming
- Would take weeks/months to implement correctly

**Verdict**: Not realistic for this project

---

## 3. Current Mitigation Strategy

### 3.1 Acknowledge Limitation

**We accept that voice functionality is currently unavailable due to library limitations.**

### 3.2 User Communication

When users encounter voice-related errors:

```go
// In error messages
"⚠️ 음성 기능은 현재 Discord API 호환성 문제로 일시적으로 사용할 수 없습니다."
"Voice functionality is temporarily unavailable due to Discord API compatibility issues."
```

### 3.3 Monitoring Strategy

1. **Watch discordgo repository**:
   - Monitor PR #1593 progress
   - Check for official releases (v0.30.0 or later)
   - Watch for encryption mode updates

2. **Check Discord API changes**:
   - Monitor Discord developer documentation
   - Track voice connection requirements

3. **Community engagement**:
   - Follow discordgo GitHub issues
   - Watch for community solutions

---

## 4. Future Resolution Plan

### 4.1 When Official Fix is Available

**해결된 공식 배포가 나오면 해결할 예정입니다.**

When discordgo releases an official version with modern encryption mode support:

1. **Immediate actions**:
   - Update to new discordgo version
   - Test voice functionality thoroughly
   - Update go.mod dependencies

2. **Code changes (if needed)**:
   - Adapt to any API changes
   - Update voice connection logic
   - Refactor if breaking changes exist

3. **Testing plan**:
   - Verify voice connection stability
   - Test TTS functionality end-to-end
   - Confirm encryption mode negotiation works

### 4.2 Expected Timeline

**Unknown** - Depends on discordgo maintainer

Possibilities:
- PR #1593 gets completed and merged
- New maintainer takes over the project
- Alternative solution emerges from community

### 4.3 Alternative Long-term Solutions

If discordgo never fixes this issue:

1. **Fork and maintain** discordgo ourselves
   - Complete PR #1593 work
   - Maintain fork indefinitely
   - High maintenance burden

2. **Switch to different language/library**:
   - discord.py (Python) - actively maintained
   - discord.js (Node.js) - actively maintained
   - Would require complete bot rewrite

3. **Disable voice features entirely**:
   - Focus on text-based features only
   - Remove TTS functionality
   - Simplest but loses key feature

---

## 5. Technical Details for Future Implementation

### 5.1 What Needs to Change in discordgo

The library needs to:

1. **Negotiate encryption modes dynamically**:
   ```go
   // Instead of hardcoding:
   mode: "xsalsa20_poly1305"

   // Should select from server-provided modes:
   supportedModes := readyPacket.Modes
   selectedMode := selectBestMode(supportedModes)
   // Priority: aead_aes256_gcm_rtpsize > aead_xchacha20_poly1305_rtpsize
   ```

2. **Implement modern encryption**:
   - Add AES-256-GCM AEAD cipher
   - Add XChaCha20-Poly1305 AEAD cipher
   - Support RTP size variant for both

3. **Update Voice Gateway to v8**:
   - New opcode handling
   - Updated handshake flow
   - Voice connection resumption

### 5.2 Code Impact on Our Bot (When Fix Available)

Minimal impact expected:

**Files that may need updates**:
- `internal/tts/service.go` - Voice connection management
- `internal/bot/commands.go` - Command handlers

**Likely API changes**:
```go
// If context support is added:
// Before
JoinVoiceChannel(session, guildID, channelID)

// After (potential)
JoinVoiceChannel(ctx, session, guildID, channelID)
```

**Configuration changes**:
- May need new environment variables for voice settings
- Possible new options for encryption mode preferences

---

## 6. Current Bot Behavior

### 6.1 What Happens Now

When user tries to use TTS:

1. User runs `/tts 채널` command
2. Bot attempts to join voice channel
3. Discord rejects with 4016 error
4. Bot enters reconnection loop
5. Command times out after 5 seconds
6. User sees error message
7. TTS does not work

### 6.2 Error Messages Users See

```
❌ 오류
음성 채널 접속에 실패했습니다.
```

### 6.3 Logs Generated

```
[DG0] voice.go:403:wsListen() voice endpoint xxx websocket closed unexpectantly,
      websocket: close 4016: Unknown encryption mode.
[DG0] voice.go:199:Close() error closing websocket, websocket: close sent
ERRO Failed to join voice channel: failed to join voice channel: timeout waiting for voice
```

---

## 7. Conclusion

### 7.1 Summary

- **Problem**: Discord no longer supports old encryption modes
- **Impact**: Voice functionality is 100% broken
- **Cause**: discordgo library does not support modern encryption
- **Status**: **No solution currently available**
- **Future**: Will fix when official library update is released

### 7.2 Recommendation

**Wait for official discordgo fix** - Do not attempt workarounds or use incomplete PRs

**Reasons**:
- PR #1593 is incomplete and has unresolved issues
- Using unofficial forks introduces stability and security risks
- Official fix will be properly tested and maintained
- Alternative solutions require too much effort

**Meanwhile**:
- Document the limitation clearly
- Inform users that voice features are temporarily unavailable
- Monitor discordgo repository for updates
- Keep all other bot functionality working perfectly

### 7.3 Key Takeaway

**discordgo는 Discord가 요구하는 최신 암호화 모드(`aead_aes256_gcm_rtpsize`, `aead_xchacha20_poly1305_rtpsize`)를 지원하지 않아 음성 기능이 작동하지 않거나 불안정한 상태입니다. 이 문제는 아직 해결되지 않았다. 해결된 공식 배포가 나오면 해결할 예정이다.**

---

## 8. References

- **Discord Voice Documentation**: https://discord.com/developers/docs/topics/voice-connections
- **discordgo Issue #1657**: https://github.com/bwmarrin/discordgo/issues/1657
- **discordgo PR #1593**: https://github.com/bwmarrin/discordgo/pull/1593 (incomplete)
- **Discord Encryption Deprecation**: Effective Nov 18, 2024
- **discordgo Latest Release**: v0.29.0 (May 24, 2024)

---

**Document Status**: Current as of Nov 12, 2025
**Last Updated**: Nov 12, 2025
**Next Review**: When discordgo releases v0.30.0 or PR #1593 is merged
