module poolbot

go 1.25.9

require (
	github.com/bwmarrin/discordgo v0.29.0
	github.com/disgoorg/disgo v0.19.3
	github.com/disgoorg/godave/golibdave v0.1.1-0.20260214205329-977ec02b706f
	github.com/disgoorg/snowflake/v2 v2.0.3
	github.com/jackc/pgx/v5 v5.7.2
	github.com/joho/godotenv v1.5.1
	github.com/natefinch/lumberjack v2.0.0+incompatible
	github.com/sirupsen/logrus v1.9.3
)

replace github.com/bwmarrin/discordgo => github.com/snowykr/discordgo-fork v0.0.0-20260412202635-3db692b80e1a

require (
	github.com/BurntSushi/toml v1.5.0 // indirect
	github.com/cloudflare/circl v1.6.3 // indirect
	github.com/disgoorg/godave v0.1.0 // indirect
	github.com/disgoorg/godave/libdave v0.1.0 // indirect
	github.com/disgoorg/json/v2 v2.0.0 // indirect
	github.com/disgoorg/omit v1.0.0 // indirect
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/klauspost/compress v1.18.4 // indirect
	github.com/sasha-s/go-csync v0.0.0-20240107134140-fcbab37b09ad // indirect
	golang.org/x/crypto v0.48.0 // indirect
	golang.org/x/sync v0.19.0 // indirect
	golang.org/x/sys v0.41.0 // indirect
	golang.org/x/text v0.34.0 // indirect
	gopkg.in/natefinch/lumberjack.v2 v2.2.1 // indirect
	gopkg.in/yaml.v2 v2.4.0 // indirect
)
