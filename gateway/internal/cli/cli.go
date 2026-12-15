// Package cli holds small helpers shared by the commands.
package cli

import (
	"log/slog"
	"os"
	"strings"
)

// Env returns the environment variable key, or def when it is unset or empty.
// Commands use it as the default of a flag, so flags override the environment.
func Env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// Logger returns a text logger on stderr at the given level name.
func Logger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}
