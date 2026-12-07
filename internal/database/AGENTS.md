# DATABASE PACKAGE GUIDE

## OVERVIEW

`internal/database` owns PostgreSQL connection setup, embedded SQL migrations, repository methods, and concurrency-sensitive persistence contracts.

## STRUCTURE

```
internal/database/
|-- database.go              # connection, migration runner, embedded SQL
|-- repository.go            # cleanup, TTS, role-grant, receipt, expiry queries
|-- migrations/*.sql         # ordered migration chain
|-- migration_test.go        # migration ordering and schema behavior
|-- repository_test.go       # repository behavior coverage
`-- repository_postgres_test.go # live PostgreSQL lock/concurrency proofs
```

## WHERE TO LOOK

| Task | Location | Notes |
| --- | --- | --- |
| Add schema | `migrations/NNN_name.sql`, `database.go` | Add the SQL file and its `embeddedMigrations` entry. Never edit an applied file: its checksum is recorded and a mismatch stops startup. |
| Cleanup config | `repository.go`, `internal/models/channel.go` | Generation and mode canonicalization matter. |
| Message expiries | `repository.go`, `internal/models/message_expiry.go` | Claim/release/delete paths use lease semantics. |
| TTS config/roles | `repository.go`, `internal/models/tts.go` | Role grants, recoveries, receipts, and fallback markers are bot reconciliation inputs. |
| PostgreSQL proof | `repository_postgres_test.go`, `migration_test.go` | Docker-backed tests skip when Docker is unavailable. |

## CONVENTIONS

- Migration filenames are zero-padded and ordered: `NNN_description.sql`.
- `database.go` embeds `migrations/*.sql`, and `embeddedMigrations` lists each version and file explicitly. Keep both in sync.
- Keep repository methods transactional where they already are. Many writes rely on generation matching, CTEs, row locks, or lease tokens.
- Preserve nullable string normalization helpers; empty-string versus `NULL` changes behavior in TTS config and role grants.
- Update `internal/models` with schema changes, then update bot/database tests that consume those fields.

## ANTI-PATTERNS

- Do not bypass `schema_migrations`; tests assert local migration history compatibility.
- Do not weaken lock-timeout or barrier tests in `repository_postgres_test.go`; they prove race behavior.
- Do not make message-expiry lease tokens predictable.

## TESTS

```bash
go test ./internal/database
go test ./internal/database -run Postgres -v
```

Run broader bot tests when changing TTS role-grant, receipt, fallback, cleanup-generation, or message-expiry semantics.
