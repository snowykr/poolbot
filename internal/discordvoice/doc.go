// Package discordvoice isolates PoolBot's Discord voice transport strategy.
//
// The repo keeps github.com/bwmarrin/discordgo v0.29.0 for the general Discord
// REST and gateway APIs, but voice transport is intentionally fenced behind this
// package and internal/bot/voice_adapter.go. The local seam exists because the
// upstream v0.29.0 voice implementation still uses the legacy default voice
// gateway/encryption flow (`voice.go` negotiates `xsalsa20_poly1305` without the
// newer Discord voice gateway versioning), while the patch basis we need for the
// Melo playback path is the modernized voice overhaul discussed in
// https://github.com/bwmarrin/discordgo/pull/1593.
//
// Keeping the voice strategy repo-local avoids a floating fork dependency,
// keeps Docker/CI builds credential-free, and confines future voice transport
// patching to one internal boundary instead of leaking fork details through the
// rest of the bot runtime.
package discordvoice
