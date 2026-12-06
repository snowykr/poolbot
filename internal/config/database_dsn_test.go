package config

import (
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestDatabaseDSNRoundTripsSpecialCharacters(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{
			name: "plain values",
			cfg:  Config{DatabaseHost: "localhost", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "secret", DatabaseName: "poolbot", DatabaseSSLMode: "disable"},
		},
		{
			name: "password with space",
			cfg:  Config{DatabaseHost: "localhost", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "two words", DatabaseName: "poolbot", DatabaseSSLMode: "disable"},
		},
		{
			name: "password with single quote",
			cfg:  Config{DatabaseHost: "localhost", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "it's", DatabaseName: "poolbot", DatabaseSSLMode: "disable"},
		},
		{
			name: "password with backslash",
			cfg:  Config{DatabaseHost: "localhost", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: `back\slash\\'`, DatabaseName: "poolbot", DatabaseSSLMode: "disable"},
		},
		{
			name: "password with URL delimiters",
			cfg:  Config{DatabaseHost: "localhost", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "a@b:c/d%e?f#g&h=i+j", DatabaseName: "poolbot", DatabaseSSLMode: "disable"},
		},
		{
			name: "user and database name with special characters",
			cfg:  Config{DatabaseHost: "db.internal", DatabasePort: "6543", DatabaseUser: "pool bot@corp", DatabasePassword: "secret", DatabaseName: "pool/bot %1", DatabaseSSLMode: "disable"},
		},
		{
			name: "ipv6 host",
			cfg:  Config{DatabaseHost: "::1", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "secret", DatabaseName: "poolbot", DatabaseSSLMode: "disable"},
		},
		{
			name: "unix socket host",
			cfg:  Config{DatabaseHost: "/var/run/postgresql", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "secret", DatabaseName: "poolbot", DatabaseSSLMode: "disable"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := pgx.ParseConfig(tc.cfg.DatabaseDSN())
			if err != nil {
				t.Fatalf("pgx rejected the DSN: %v", err)
			}

			if parsed.Host != tc.cfg.DatabaseHost {
				t.Fatalf("expected host %q, got %q", tc.cfg.DatabaseHost, parsed.Host)
			}
			if got := strconv.Itoa(int(parsed.Port)); got != tc.cfg.DatabasePort {
				t.Fatalf("expected port %q, got %q", tc.cfg.DatabasePort, got)
			}
			if parsed.User != tc.cfg.DatabaseUser {
				t.Fatalf("expected user %q, got %q", tc.cfg.DatabaseUser, parsed.User)
			}
			if parsed.Password != tc.cfg.DatabasePassword {
				t.Fatalf("expected password %q, got %q", tc.cfg.DatabasePassword, parsed.Password)
			}
			if parsed.Database != tc.cfg.DatabaseName {
				t.Fatalf("expected database %q, got %q", tc.cfg.DatabaseName, parsed.Database)
			}
			if parsed.TLSConfig != nil {
				t.Fatalf("expected sslmode=disable to leave TLS off, got %+v", parsed.TLSConfig)
			}
			if len(parsed.RuntimeParams) != 0 {
				t.Fatalf("expected no stray runtime parameters, got %+v", parsed.RuntimeParams)
			}
		})
	}
}
