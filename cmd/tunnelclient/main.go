// Command tunnelclient exposes the RaylTunnel client as connect/status commands.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"github.com/rialsoft/tunnelclient/internal/cli"
	"github.com/rialsoft/tunnelclient/internal/config"
)

// version is overridden at build time with -ldflags "-X main.version=...".
var version = "dev"

func usage() {
	fmt.Fprintf(os.Stderr, `RaylTunnel client %s

Usage:
  tunnelclient connect [flags]
  tunnelclient status  [flags]

Flags:
  -server URL              tunnel server base URL (or RAYLTUNNEL_SERVER)
  -token TOKEN             auth token (or RAYLTUNNEL_TOKEN)
  -route PREFIX=TARGET     local mapping, repeatable
  -config FILE             YAML configuration file
  -insecure                skip TLS verification (development only)
  -allow-non-loopback      allow non-loopback targets (unsafe)
  -log-level LEVEL         debug|info|warn|error
  -version                 print version and exit
`, version)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	if cmd == "-version" || cmd == "--version" || cmd == "-h" || cmd == "--help" || cmd == "help" {
		if cmd == "-version" || cmd == "--version" {
			fmt.Println(version)
			return
		}
		usage()
		return
	}
	if cmd != "connect" && cmd != "status" {
		usage()
		os.Exit(2)
	}

	cfg, err := config.Load(os.Args[2:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	switch cmd {
	case "connect":
		err = cli.RunConnect(ctx, cfg)
	case "status":
		err = cli.RunStatus(ctx, cfg)
	}
	if err != nil && err != context.Canceled && err != context.DeadlineExceeded {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
