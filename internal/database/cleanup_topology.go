package database

import (
	"context"
	"database/sql"
	"fmt"
)

// CleanupTopologyVersion identifies the observed guild and channel lifetimes.
// A missing fence row starts active at version zero.
type CleanupTopologyVersion struct {
	Guild   int64
	Channel int64
}

const readCleanupTopologyQuery = `
	SELECT COALESCE(g.version, 0), COALESCE(c.version, 0),
	       NOT (COALESCE(g.retired, FALSE) OR COALESCE(c.retired, FALSE))
	FROM (VALUES ($1::text, $2::text)) AS scope(guild_id, channel_id)
	LEFT JOIN cleanup_topology_guilds AS g ON g.guild_id = scope.guild_id
	LEFT JOIN cleanup_topology_channels AS c ON c.guild_id = scope.guild_id AND c.channel_id = scope.channel_id
`

// ReadCleanupTopology returns the scope's lifetime token and whether it is active.
// An empty channel ID projects just the guild lifetime and active state. The read
// does not materialize fence rows or reserve the returned lifetime for a writer.
func (d *Database) ReadCleanupTopology(ctx context.Context, guildID, channelID string) (CleanupTopologyVersion, bool, error) {
	if guildID == "" || guildID == "0" || channelID == "0" {
		return CleanupTopologyVersion{}, false, fmt.Errorf("invalid cleanup topology guild ID")
	}
	return scanCleanupTopology(d.db.QueryRowContext(ctx, readCleanupTopologyQuery, guildID, channelID))
}

// ListActiveCleanupTopologyGuildIDs includes legacy scopes with no fence row.
// Feature configuration is not cleanup work and does not seed the inventory.
func (d *Database) ListActiveCleanupTopologyGuildIDs(ctx context.Context) ([]string, error) {
	rows, err := d.db.QueryContext(ctx, `
		SELECT scope.guild_id
		FROM (
			SELECT guild_id FROM cleanup_topology_guilds
			UNION SELECT guild_id FROM channels
			UNION SELECT guild_id FROM message_expiries
			UNION SELECT guild_id FROM music_notice_intents
		) AS scope
		LEFT JOIN cleanup_topology_guilds AS g ON g.guild_id = scope.guild_id
		WHERE NOT COALESCE(g.retired, FALSE)
		ORDER BY scope.guild_id
	`)
	if err != nil {
		return nil, fmt.Errorf("list persisted cleanup guilds: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan persisted cleanup guild: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate persisted cleanup guilds: %w", err)
	}
	return ids, nil
}

func scanCleanupTopology(row rowScanner) (CleanupTopologyVersion, bool, error) {
	var version CleanupTopologyVersion
	var active bool
	if err := row.Scan(&version.Guild, &version.Channel, &active); err != nil {
		return CleanupTopologyVersion{}, false, fmt.Errorf("read cleanup topology: %w", err)
	}
	return version, active, nil
}

// lockCleanupTopology requires a READ COMMITTED transaction. Scope writers must
// call it before taking any policy, intent, or expiry lock. The guild row also
// serializes channel tombstones, so an absent channel row need not be created.
func lockCleanupTopology(ctx context.Context, tx *sql.Tx, guildID, channelID string) (CleanupTopologyVersion, bool, error) {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO cleanup_topology_guilds (guild_id) VALUES ($1)
		ON CONFLICT (guild_id) DO NOTHING
	`, guildID); err != nil {
		return CleanupTopologyVersion{}, false, fmt.Errorf("materialize cleanup topology guild: %w", err)
	}
	var locked int
	if err := tx.QueryRowContext(ctx, `
		SELECT 1 FROM cleanup_topology_guilds WHERE guild_id = $1 FOR UPDATE
	`, guildID).Scan(&locked); err != nil {
		return CleanupTopologyVersion{}, false, fmt.Errorf("lock cleanup topology guild: %w", err)
	}
	// A separate statement sees a channel retirement committed while waiting
	// for the guild lock, even when the guild row itself did not change.
	return scanCleanupTopology(tx.QueryRowContext(ctx, readCleanupTopologyQuery, guildID, channelID))
}

// ActivateCleanupTopologyGuild confirms current membership or advances a retired
// guild into a new lifetime. Ordinary Ready/Available for a guild already active
// does not invalidate current work. Permanent channel tombstones are not cleared.
// stillCurrent has the same requirements as in RetireCleanupTopology.
func (d *Database) ActivateCleanupTopologyGuild(ctx context.Context, guildID string, stillCurrent func() bool) (bool, error) {
	if guildID == "" || guildID == "0" || stillCurrent == nil {
		return false, fmt.Errorf("invalid cleanup topology activation scope")
	}
	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin cleanup topology activation: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	_, active, err := lockCleanupTopology(ctx, tx, guildID, "")
	if err != nil {
		return false, err
	}
	if !stillCurrent() {
		return false, nil
	}
	if active {
		return true, nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE cleanup_topology_guilds SET version = version + 1, retired = FALSE WHERE guild_id = $1
	`, guildID); err != nil {
		return false, fmt.Errorf("write cleanup topology activation fence: %w", err)
	}
	if !stillCurrent() {
		return false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit cleanup topology activation: %w", err)
	}
	return true, nil
}

// CleanupTopologyDeletedPolicy identifies a channel policy deleted by retirement.
type CleanupTopologyDeletedPolicy struct {
	GuildID        string
	ChannelID      string
	PolicyRevision int64
}

// RetireCleanupTopology retires the exact lifetime and deletes its policies and
// expiries atomically. A guild retirement (empty channel ID, Channel == 0) preserves
// unresolved notice markers without their leases or scan cursors. A permanent
// channel retirement deletes its markers. Only a successful commit returns true and the deleted
// channel policies, in unspecified order. If no policies were deleted, the slice
// is nil. A no-op returns false, nil, nil; an error returns false and no policies,
// even when the commit outcome is unknown.
// stillCurrent must be non-nil and safe to call synchronously under the guild lock;
// it must not wait on the transaction or other work that needs the same lock.
func (d *Database) RetireCleanupTopology(ctx context.Context, guildID, channelID string, expected CleanupTopologyVersion, stillCurrent func() bool) (bool, []CleanupTopologyDeletedPolicy, error) {
	if guildID == "" || guildID == "0" || channelID == "0" || expected.Guild < 0 || expected.Channel < 0 || (channelID == "" && expected.Channel != 0) || stillCurrent == nil {
		return false, nil, fmt.Errorf("invalid cleanup topology retirement scope")
	}

	tx, err := d.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, nil, fmt.Errorf("begin cleanup topology retirement: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	current, active, err := lockCleanupTopology(ctx, tx, guildID, channelID)
	if err != nil {
		return false, nil, err
	}
	if cleanupTopologyAlreadyRetired(channelID, current, active) || current != expected || !stillCurrent() {
		return false, nil, nil
	}

	where := " WHERE guild_id = $1"
	args := []any{guildID}
	if channelID != "" {
		where += " AND channel_id = $2"
		args = append(args, channelID)
	}
	deleted, err := deleteCleanupTopologyPolicies(ctx, tx, where, args...)
	if err != nil {
		return false, nil, err
	}
	// Take intent locks before expiry locks, as promotion does. An arm alone
	// cannot tell us whether Discord accepted the POST. Keep it as evidence
	// across guild leave, but invalidate all prior recovery ownership atomically.
	if channelID == "" {
		_, err = tx.ExecContext(ctx, `
			UPDATE music_notice_intents
			SET lease_token = NULL, lease_until = NULL, before_message_id = NULL
			WHERE guild_id = $1
		`, guildID)
	} else {
		_, err = tx.ExecContext(ctx, "DELETE FROM music_notice_intents"+where, args...)
	}
	if err != nil {
		return false, nil, fmt.Errorf("retire cleanup topology notice intents: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM message_expiries"+where, args...); err != nil {
		return false, nil, fmt.Errorf("delete retired cleanup topology rows from message_expiries: %w", err)
	}

	// Check the expected lifetime again before publishing the fence. The guild
	// lock remains held through the final local check and commit.
	current, active, err = scanCleanupTopology(tx.QueryRowContext(ctx, readCleanupTopologyQuery, guildID, channelID))
	if err != nil {
		return false, nil, err
	}
	if cleanupTopologyAlreadyRetired(channelID, current, active) || current != expected {
		return false, nil, nil
	}
	if channelID == "" {
		_, err = tx.ExecContext(ctx, `
			UPDATE cleanup_topology_guilds SET version = version + 1, retired = TRUE WHERE guild_id = $1
		`, guildID)
	} else {
		_, err = tx.ExecContext(ctx, `
			INSERT INTO cleanup_topology_channels (guild_id, channel_id, version, retired) VALUES ($1, $2, 1, TRUE)
		`, guildID, channelID)
	}
	if err != nil {
		return false, nil, fmt.Errorf("write cleanup topology retirement fence: %w", err)
	}
	if !stillCurrent() {
		return false, nil, nil
	}
	if err := tx.Commit(); err != nil {
		return false, nil, fmt.Errorf("commit cleanup topology retirement: %w", err)
	}
	return true, deleted, nil
}

func cleanupTopologyAlreadyRetired(channelID string, version CleanupTopologyVersion, active bool) bool {
	if channelID == "" {
		return !active
	}
	// A channel token is nonzero only for a permanent channel tombstone.
	// A guild leave cannot stand in for it: rejoin reopens the guild only.
	return version.Channel != 0
}

func deleteCleanupTopologyPolicies(ctx context.Context, tx *sql.Tx, where string, args ...any) ([]CleanupTopologyDeletedPolicy, error) {
	rows, err := tx.QueryContext(ctx, "DELETE FROM channels"+where+" RETURNING guild_id, channel_id, policy_revision", args...)
	if err != nil {
		return nil, fmt.Errorf("delete retired cleanup topology rows from channels: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var deleted []CleanupTopologyDeletedPolicy
	for rows.Next() {
		var policy CleanupTopologyDeletedPolicy
		if err := rows.Scan(&policy.GuildID, &policy.ChannelID, &policy.PolicyRevision); err != nil {
			return nil, fmt.Errorf("scan retired cleanup topology policy: %w", err)
		}
		deleted = append(deleted, policy)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read retired cleanup topology policies: %w", err)
	}
	return deleted, nil
}
