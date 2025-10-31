package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type ChannelConfig struct {
	Option       string  `json:"option"`
	Interval     int     `json:"interval"`
	LastActivity *string `json:"last_activity"`
	Enabled      bool    `json:"enabled"`
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run migrate_json_to_sqlite.go <json_file> <db_file>")
		fmt.Println("Example: go run migrate_json_to_sqlite.go json_files/channels.json data/poolbot.db")
		os.Exit(1)
	}

	jsonFile := os.Args[1]
	dbFile := os.Args[2]

	data, err := os.ReadFile(jsonFile)
	if err != nil {
		log.Fatalf("Failed to read JSON file: %v", err)
	}

	var channels map[string]map[string]ChannelConfig
	if err := json.Unmarshal(data, &channels); err != nil {
		log.Fatalf("Failed to parse JSON: %v", err)
	}

	db, err := sql.Open("sqlite3", dbFile)
	if err != nil {
		log.Fatalf("Failed to open database: %v", err)
	}
	defer db.Close()

	createTableSQL := `
	CREATE TABLE IF NOT EXISTS channels (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		guild_id TEXT NOT NULL,
		channel_id TEXT NOT NULL,
		enabled BOOLEAN NOT NULL DEFAULT 1,
		option TEXT NOT NULL DEFAULT 'periodic',
		interval INTEGER NOT NULL DEFAULT 60,
		last_activity DATETIME,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		UNIQUE(guild_id, channel_id)
	);
	`

	if _, err := db.Exec(createTableSQL); err != nil {
		log.Fatalf("Failed to create table: %v", err)
	}

	insertSQL := `
	INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
	VALUES (?, ?, ?, ?, ?, ?)
	ON CONFLICT(guild_id, channel_id) 
	DO UPDATE SET 
		enabled = excluded.enabled,
		option = excluded.option,
		interval = excluded.interval,
		last_activity = excluded.last_activity,
		updated_at = CURRENT_TIMESTAMP
	`

	stmt, err := db.Prepare(insertSQL)
	if err != nil {
		log.Fatalf("Failed to prepare statement: %v", err)
	}
	defer stmt.Close()

	count := 0
	for guildID, guildChannels := range channels {
		for channelID, config := range guildChannels {
			var lastActivity *time.Time
			if config.LastActivity != nil && *config.LastActivity != "" && *config.LastActivity != "null" {
				t, err := time.Parse(time.RFC3339, *config.LastActivity)
				if err == nil {
					lastActivity = &t
				}
			}

			_, err := stmt.Exec(
				guildID,
				channelID,
				config.Enabled,
				config.Option,
				config.Interval,
				lastActivity,
			)
			if err != nil {
				log.Printf("Failed to insert channel %s:%s: %v", guildID, channelID, err)
				continue
			}
			count++
		}
	}

	fmt.Printf("Successfully migrated %d channels from JSON to SQLite\n", count)
}
