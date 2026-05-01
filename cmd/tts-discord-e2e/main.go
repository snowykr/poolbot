// Command tts-discord-e2e runs the live two-bot Discord voice probe.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"poolbot/internal/discorde2e"
)

func main() {
	cfg, err := discorde2e.LoadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load Discord E2E config: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, os.Interrupt)
	defer stop()

	result, runErr := discorde2e.Run(ctx, cfg)
	if result != nil {
		if err := discorde2e.WriteResult(os.Stdout, result); err != nil {
			fmt.Fprintf(os.Stderr, "failed to write Discord E2E result: %v\n", err)
			os.Exit(1)
		}
	}
	if runErr != nil {
		fmt.Fprintf(os.Stderr, "Discord E2E probe failed: %v\n", runErr)
		os.Exit(1)
	}
}
