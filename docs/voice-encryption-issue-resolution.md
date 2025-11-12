# Discord Voice Encryption Mode Issue - Root Cause Analysis & Resolution Strategy

## Executive Summary

**Status**: CRITICAL - Voice functionality is completely broken due to Discord API incompatibility

**Root Cause**: discordgo v0.29.0 uses deprecated encryption mode that Discord no longer supports (as of Nov 18, 2024)

**Impact**: 100% failure rate on all voice connections - TTS functionality is non-operational

**Estimated Fix Time**: 3-4 hours (dependency update + code refactoring + testing)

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
| Jan 18, 2025 | PR #1593 opened to fix encryption mode support |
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

## 2. Solution Analysis

### 2.1 Option 1: Use PR #1593 (Voice Overhaul) ✅ **RECOMMENDED**

**Status**: Open PR, not yet merged, but tested and working by community

**What it fixes**:
- ✅ Adds support for `aead_xchacha20_poly1305_rtpsize`
- ✅ Adds support for `aead_aes256_gcm_rtpsize`
- ✅ Updates to Voice Gateway v8
- ✅ Adds context-based connection management
- ✅ Implements proper connection resumption

**Verified by community**:
> "I've tried it on my bot, and that indeed fixes it for me." - Issue #1657 comment

**Implementation method**:
```go
// go.mod
replace github.com/bwmarrin/discordgo => github.com/ozraru/discordgo v0.0.0-20250118000000-xxxxxxxxxxxxx
```

**Pros**:
- ✅ Complete fix for encryption mode issue
- ✅ Better voice connection handling
- ✅ Community-tested
- ✅ Modern context-based API

**Cons**:
- ⚠️ Breaking API changes (requires code refactoring)
- ⚠️ Not officially merged (using fork)
- ⚠️ Need to track PR progress for official release

### 2.2 Option 2: Wait for Official Fix ❌ **NOT VIABLE**

**Status**: No timeline for official fix

**Why not viable**:
- ❌ No activity from maintainer on merging PR #1593
- ❌ Issue #1657 remains open since Sept 2025
- ❌ Voice functionality is completely broken NOW
- ❌ Cannot wait indefinitely for merge

### 2.3 Option 3: Fork and Maintain ❌ **NOT RECOMMENDED**

**Why not recommended**:
- ❌ PR #1593 already exists with complete solution
- ❌ High maintenance burden
- ❌ Duplicate work

---

## 3. Resolution Strategy (Option 1)

### 3.1 High-Level Plan

**Phase 1**: Update dependency to PR #1593 fork
**Phase 2**: Refactor code for new API
**Phase 3**: Test and validate
**Phase 4**: Document changes and monitor for official merge

### 3.2 Detailed Implementation Plan

#### Phase 1: Update Dependency (30 minutes)

**Step 1.1**: Find correct commit hash from PR #1593
```bash
# Get the latest commit from ozraru's PR branch
git ls-remote https://github.com/ozraru/discordgo.git
```

**Step 1.2**: Add replace directive to go.mod
```go
// go.mod
require (
    github.com/bwmarrin/discordgo v0.29.0
    // ... other deps
)

replace github.com/bwmarrin/discordgo => github.com/ozraru/discordgo v0.0.0-[timestamp]-[commit-hash]
```

**Step 1.3**: Update dependencies
```bash
go mod tidy
go mod download
```

#### Phase 2: Code Refactoring (2 hours)

**Files to modify**:
1. `internal/tts/service.go` - Voice connection management
2. `internal/tts/elevenlabs.go` - Context propagation (if needed)
3. Any other files calling voice methods

**Critical API Changes**:

##### Change 1: JoinVoiceChannel() - Add Context Support

**File**: `internal/tts/service.go:61-92`

**Before**:
```go
func (s *Service) JoinVoiceChannel(session *discordgo.Session, guildID, channelID string) error {
    // ...
    voiceConn, err := session.ChannelVoiceJoin(guildID, channelID, false, true)
    if err != nil {
        return fmt.Errorf("failed to join voice channel: %w", err)
    }
    // ...
}
```

**After**:
```go
func (s *Service) JoinVoiceChannel(ctx context.Context, session *discordgo.Session, guildID, channelID string) error {
    // Add timeout for voice connection
    joinCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
    defer cancel()

    // Use new API with context
    voiceConn, err := session.ChannelVoiceJoin(joinCtx, guildID, channelID, false, true)
    if err != nil {
        return fmt.Errorf("failed to join voice channel: %w", err)
    }
    // ...
}
```

##### Change 2: LeaveVoiceChannel() - Add Context Support

**File**: `internal/tts/service.go:94-111`

**Before**:
```go
func (s *Service) LeaveVoiceChannel(guildID string) error {
    // ...
    if err := vc.VoiceConn.Disconnect(); err != nil {
        return fmt.Errorf("failed to disconnect: %w", err)
    }
    // ...
}
```

**After**:
```go
func (s *Service) LeaveVoiceChannel(ctx context.Context, guildID string) error {
    // ...
    // Use context with timeout
    disconnectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
    defer cancel()

    if err := vc.VoiceConn.Disconnect(disconnectCtx); err != nil {
        return fmt.Errorf("failed to disconnect: %w", err)
    }
    // ...
}
```

##### Change 3: JoinVoiceChannel() - Disconnect Previous Connection

**File**: `internal/tts/service.go:72-75`

**Before**:
```go
// Leave current channel
if err := vc.VoiceConn.Disconnect(); err != nil {
    logger.Warn("Failed to disconnect from previous voice channel: %v", err)
}
```

**After**:
```go
// Leave current channel with context
disconnectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
if err := vc.VoiceConn.Disconnect(disconnectCtx); err != nil {
    logger.Warn("Failed to disconnect from previous voice channel: %v", err)
}
cancel()
```

##### Change 4: Close() - Disconnect All Connections

**File**: `internal/tts/service.go:344-357`

**Before**:
```go
func (s *Service) Close() {
    s.mu.Lock()
    defer s.mu.Unlock()

    for guildID, vc := range s.voiceConnections {
        if err := vc.VoiceConn.Disconnect(); err != nil {
            logger.Error("Failed to disconnect from voice channel in guild %s: %v", guildID, err)
        }
    }
    // ...
}
```

**After**:
```go
func (s *Service) Close(ctx context.Context) {
    s.mu.Lock()
    defer s.mu.Unlock()

    for guildID, vc := range s.voiceConnections {
        // Use context with timeout for cleanup
        disconnectCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
        if err := vc.VoiceConn.Disconnect(disconnectCtx); err != nil {
            logger.Error("Failed to disconnect from voice channel in guild %s: %v", guildID, err)
        }
        cancel()
    }
    // ...
}
```

##### Change 5: Update Command Handler

**File**: `internal/bot/commands.go:649`

**Before**:
```go
// Join voice channel
if err := b.ttsService.JoinVoiceChannel(s, guildID, voiceChannelID); err != nil {
    logger.Error("Failed to join voice channel: %v", err)
    b.followUpWithEmbed(s, i, "❌ 오류", "음성 채널 접속에 실패했습니다.", 0xED4245)
    return
}
```

**After**:
```go
// Join voice channel with context (15 second timeout for user command)
ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
defer cancel()

if err := b.ttsService.JoinVoiceChannel(ctx, s, guildID, voiceChannelID); err != nil {
    logger.Error("Failed to join voice channel: %v", err)
    b.followUpWithEmbed(s, i, "❌ 오류", "음성 채널 접속에 실패했습니다.", 0xED4245)
    return
}
```

##### Change 6: Update Bot Shutdown

**File**: `internal/bot/bot.go` (shutdown logic)

Need to ensure proper context is passed to `Close()`:

```go
// In shutdown handler
func (b *Bot) Shutdown() {
    // Create context with timeout for graceful shutdown
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()

    // Close TTS service with context
    if b.ttsService != nil {
        b.ttsService.Close(ctx)
    }

    // Close Discord session
    b.session.Close()
}
```

#### Phase 3: Testing (1 hour)

**Test Cases**:

1. **Voice Connection Test**
   - ✅ Bot joins voice channel successfully
   - ✅ No 4016 encryption mode errors
   - ✅ Connection reaches Ready state within timeout
   - ✅ Logs show correct encryption mode negotiation

2. **TTS Functionality Test**
   - ✅ `/tts 채널` command works
   - ✅ Bot joins voice channel without errors
   - ✅ Command returns success message
   - ✅ User messages in TTS channel are spoken

3. **Connection Management Test**
   - ✅ Bot switches voice channels correctly
   - ✅ Disconnect works properly
   - ✅ Multiple guilds can use TTS simultaneously
   - ✅ Graceful shutdown works

4. **Error Handling Test**
   - ✅ Timeout handling works correctly
   - ✅ Network errors are handled gracefully
   - ✅ Context cancellation works

#### Phase 4: Documentation & Monitoring (30 minutes)

**Documentation Updates**:

1. **README.md** - Note about using PR #1593 fork
2. **CHANGELOG.md** - Document the dependency change
3. **go.mod comments** - Explain the replace directive

**Monitoring Plan**:

1. Watch PR #1593 for official merge
2. Monitor discordgo releases for v0.30.0 (or next version)
3. Plan migration back to official release when available

---

## 4. Risk Assessment

### 4.1 Risks

| Risk | Impact | Likelihood | Mitigation |
|------|--------|------------|------------|
| PR #1593 has bugs | High | Low | Community-tested, we can fix if needed |
| Breaking changes cause new issues | Medium | Low | Comprehensive testing plan |
| Official library diverges from fork | Low | Medium | Monitor PR and plan migration |
| Performance degradation | Low | Low | Context adds minimal overhead |

### 4.2 Rollback Plan

If issues occur:
1. Remove replace directive from go.mod
2. Revert code changes (git revert)
3. Return to v0.29.0 (voice will still be broken)
4. Investigate alternative solutions

**Note**: There is NO viable rollback to working state with v0.29.0

---

## 5. Expected Outcomes

### 5.1 After Implementation

**Voice Connection**:
- ✅ Bot connects to voice channels using modern encryption
- ✅ No more 4016 errors
- ✅ Stable voice connections
- ✅ No disconnect/reconnect loops

**TTS Functionality**:
- ✅ `/tts 채널` command works correctly
- ✅ Messages are spoken in voice channel
- ✅ All voice preferences work
- ✅ Rate limiting functions as expected

**Code Quality**:
- ✅ Modern context-based API
- ✅ Better timeout handling
- ✅ Improved error handling
- ✅ Graceful cancellation support

### 5.2 Performance Impact

- **Minimal overhead**: Context propagation adds <1ms
- **Better resource management**: Contexts enable proper cleanup
- **Improved reliability**: Timeout handling prevents hangs

---

## 6. Alternative Approaches Considered

### 6.1 Use Different Discord Library

**Libraries evaluated**:
- `arikawa` - Complete rewrite needed
- `disgord` - Unmaintained
- `discordgo forks` - PR #1593 is the best option

**Verdict**: Stick with discordgo + PR #1593 fork

### 6.2 Implement Voice Ourselves

**Complexity**:
- Discord voice protocol is complex
- Encryption implementation requires expertise
- WebSocket + UDP handling
- Opus encoding already working

**Verdict**: Not worth the effort when fix exists

### 6.3 Disable TTS Temporarily

**Impact**: Loses core feature

**Verdict**: Not acceptable

---

## 7. Success Criteria

**Must Have**:
- ✅ Voice connections work without 4016 errors
- ✅ TTS functionality is fully operational
- ✅ No degradation in existing features
- ✅ All tests pass

**Should Have**:
- ✅ Improved error messages
- ✅ Better logging for debugging
- ✅ Documentation updated

**Nice to Have**:
- ✅ Performance improvements from context usage
- ✅ Better timeout handling

---

## 8. Next Steps

1. **Get approval** for using PR #1593 fork
2. **Execute Phase 1** - Update dependency
3. **Execute Phase 2** - Refactor code
4. **Execute Phase 3** - Test thoroughly
5. **Execute Phase 4** - Document and monitor

---

## 9. References

- Discord Voice Documentation: https://discord.com/developers/docs/topics/voice-connections
- discordgo Issue #1657: https://github.com/bwmarrin/discordgo/issues/1657
- discordgo PR #1593: https://github.com/bwmarrin/discordgo/pull/1593
- Discord Encryption Deprecation: Effective Nov 18, 2024

---

## 10. Conclusion

**Summary**: The voice encryption issue is a critical blocker caused by Discord's deprecation of old encryption modes. The solution exists in PR #1593 but requires dependency update and code refactoring.

**Recommendation**: Proceed with Option 1 (Use PR #1593 fork) immediately to restore voice functionality.

**Estimated Timeline**: 3-4 hours total implementation time

**Risk Level**: Low (community-tested solution, comprehensive testing plan)

**Impact**: HIGH - Restores 100% of TTS functionality
