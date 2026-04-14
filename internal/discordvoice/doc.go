// Package discordvoice isolates PoolBot's Discord voice transport strategy.
//
// The repo keeps the general Discord integration behind github.com/bwmarrin/discordgo
// imports, but the current go.mod temporarily replaces that module with a
// pinned remote fork revision (currently github.com/snowykr/discordgo-fork)
// to pick up DAVE/E2EE voice support for
// Discord voice channels that now reject the legacy transport with close code
// 4017 (`E2EE/DAVE protocol required`).
//
// Voice transport is still intentionally fenced behind this package and
// internal/bot/voice_adapter.go so the fork dependency remains a tactical swap.
// That keeps future rollback or upstream migration localized to one internal
// boundary instead of leaking voice-library details through the rest of the bot
// runtime.
package discordvoice
