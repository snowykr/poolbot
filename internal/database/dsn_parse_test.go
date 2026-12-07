package database

import (
	"maps"
	"testing"
	"time"

	"poolbot/internal/config"
)

func TestBotDSNsParseIntoTheIntendedConnConfig(t *testing.T) {
	for _, env := range []string{"PGCONNECT_TIMEOUT", "PGAPPNAME", "PGOPTIONS", "PGTZ", "PGSERVICE"} {
		t.Setenv(env, "")
	}

	botDSN := func(cfg config.Config) string { return cfg.DatabaseDSN() }
	sessionTimeouts := map[string]string{
		"statement_timeout":                   "30000",
		"lock_timeout":                        "10000",
		"idle_in_transaction_session_timeout": "60000",
	}

	for _, tc := range []struct {
		name          string
		dsn           string
		host          string
		port          uint16
		user          string
		password      string
		database      string
		tls           bool
		fallbacks     int
		runtimeParams map[string]string
	}{
		{
			name:          ".env.example defaults",
			dsn:           botDSN(config.Config{DatabaseHost: "poolbot_postgresql", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "change_this_to_random_password", DatabaseName: "poolbot", DatabaseSSLMode: "disable"}),
			host:          "poolbot_postgresql",
			port:          5432,
			user:          "poolbot",
			password:      "change_this_to_random_password",
			database:      "poolbot",
			runtimeParams: sessionTimeouts,
		},
		{
			name:          "base64 password over required TLS",
			dsn:           botDSN(config.Config{DatabaseHost: "db.example.com", DatabasePort: "6543", DatabaseUser: "poolbot", DatabasePassword: "q+Z/9w==abc+/def=", DatabaseName: "poolbot", DatabaseSSLMode: "require"}),
			host:          "db.example.com",
			port:          6543,
			user:          "poolbot",
			password:      "q+Z/9w==abc+/def=",
			database:      "poolbot",
			tls:           true,
			runtimeParams: sessionTimeouts,
		},
		{
			name:          "verified TLS",
			dsn:           botDSN(config.Config{DatabaseHost: "db.example.com", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "secret", DatabaseName: "poolbot", DatabaseSSLMode: "verify-full"}),
			host:          "db.example.com",
			port:          5432,
			user:          "poolbot",
			password:      "secret",
			database:      "poolbot",
			tls:           true,
			runtimeParams: sessionTimeouts,
		},
		{
			name:          "preferred TLS keeps a plaintext fallback",
			dsn:           botDSN(config.Config{DatabaseHost: "localhost", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "secret", DatabaseName: "poolbot", DatabaseSSLMode: "prefer"}),
			host:          "localhost",
			port:          5432,
			user:          "poolbot",
			password:      "secret",
			database:      "poolbot",
			tls:           true,
			fallbacks:     1,
			runtimeParams: sessionTimeouts,
		},
		{
			name:          "space and plus in user, password and database name",
			dsn:           botDSN(config.Config{DatabaseHost: "localhost", DatabasePort: "5432", DatabaseUser: "pool bot+1", DatabasePassword: " pass word+1 ", DatabaseName: "pool bot+1", DatabaseSSLMode: "disable"}),
			host:          "localhost",
			port:          5432,
			user:          "pool bot+1",
			password:      " pass word+1 ",
			database:      "pool bot+1",
			runtimeParams: sessionTimeouts,
		},
		{
			name:          "unix socket directory",
			dsn:           botDSN(config.Config{DatabaseHost: "/var/run/postgresql", DatabasePort: "5432", DatabaseUser: "poolbot", DatabasePassword: "secret", DatabaseName: "poolbot", DatabaseSSLMode: "disable"}),
			host:          "/var/run/postgresql",
			port:          5432,
			user:          "poolbot",
			password:      "secret",
			database:      "poolbot",
			runtimeParams: sessionTimeouts,
		},
		{
			name:     "test harness URL overriding a session timeout",
			dsn:      "postgres://poolbot@127.0.0.1:55432/poolbot_test?sslmode=disable&lock_timeout=250ms",
			host:     "127.0.0.1",
			port:     55432,
			user:     "poolbot",
			password: "",
			database: "poolbot_test",
			runtimeParams: map[string]string{
				"statement_timeout":                   "30000",
				"lock_timeout":                        "250ms",
				"idle_in_transaction_session_timeout": "60000",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := connConfigFromDSN(tc.dsn)
			if err != nil {
				t.Fatalf("pgx rejected the DSN: %v", err)
			}

			if parsed.Host != tc.host || parsed.Port != tc.port {
				t.Fatalf("expected %s:%d, got %s:%d", tc.host, tc.port, parsed.Host, parsed.Port)
			}
			if parsed.User != tc.user || parsed.Password != tc.password || parsed.Database != tc.database {
				t.Fatalf("expected user %q password %q database %q, got %q %q %q", tc.user, tc.password, tc.database, parsed.User, parsed.Password, parsed.Database)
			}
			if got := parsed.TLSConfig != nil; got != tc.tls {
				t.Fatalf("expected TLS %v, got %v", tc.tls, got)
			}
			if len(parsed.Fallbacks) != tc.fallbacks {
				t.Fatalf("expected %d fallbacks, got %d", tc.fallbacks, len(parsed.Fallbacks))
			}
			if parsed.ConnectTimeout != 10*time.Second {
				t.Fatalf("expected the 10s connect timeout, got %s", parsed.ConnectTimeout)
			}
			if !maps.Equal(parsed.RuntimeParams, tc.runtimeParams) {
				t.Fatalf("expected runtime params %v, got %v", tc.runtimeParams, parsed.RuntimeParams)
			}
		})
	}
}
