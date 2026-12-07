# SCRIPTS GUIDE

## OVERVIEW

`scripts` contains operational Python and shell utilities for native dependency provisioning and legacy database migration.

## WHERE TO LOOK

| Task | Location | Notes |
| --- | --- | --- |
| Native libdave | `install_libdave.sh`, `test_native_dependency_setup.py`, `test_install_libdave_extraction.py` | Checksum-pinned prebuilt path plus source-build fallback. An existing install is reused only when its version matches the pin and the library file exists. |
| Legacy DB migration | `migrate_legacy_db.py`, `test_migrate_legacy_db.py`, `test_migrate_legacy_db_gate_order.py` | Moves old bind-mount PostgreSQL data into the named-volume target. Source compatibility is checked before any container is stopped, and so is the overwrite gate when the named-volume target is already running; with a running legacy source container or a target that is not on a volume, the overwrite gate can only run after containers were stopped and removed. An overwrite dumps the target first and resets and restores in one transaction. A failure, Ctrl-C, or SIGTERM before the restore transaction starts restarts what the run stopped, including a running named-volume database container it removed; the exception is an app stack that was not on the named-volume target before the run (legacy source container, or a database not on a volume), which stays stopped once containers were removed. Once the transaction starts, app containers stay stopped unless `psql` exits 3 (restore script error, proven rollback). Other signals (SIGKILL, SIGHUP) and host failure bypass recovery. |

## CONVENTIONS

- Python script tests use `unittest`; run modules from the repo root so package imports resolve.
- Scripts are wired through `Makefile`.
- `install_libdave.sh` installs into `LOCAL_PREFIX` and verifies `pkg-config dave`.
- `LIBDAVE_*_SHA256`, `LIBDAVE_COMMIT`, `GODAVE_INSTALLER_COMMIT`, and `GODAVE_INSTALLER_SHA256` are supply-chain controls. Keep the Makefile, Dockerfile, and `install_libdave.sh` defaults aligned; `cmd/poolbot/deploy_invariants_test.go` fails when they drift.
- `migrate_legacy_db.py` is conservative by default. `ALLOW_TARGET_OVERWRITE=1` is the explicit escape hatch.
- JSON artifacts are written with sorted keys and trailing newline by the existing helpers.

## ANTI-PATTERNS

- Do not replace checksum-pinned downloads with floating URLs.
- Do not make migration overwrite behavior implicit. Keep destructive behavior opt-in through env.
- Do not run helper scripts from a random working directory unless the script explicitly supports it.

## TESTS

```bash
python -m unittest scripts.test_native_dependency_setup scripts.test_install_libdave_extraction
python -m unittest scripts.test_migrate_legacy_db scripts.test_migrate_legacy_db_gate_order
make native-deps-verify
make migrate-legacy-db-verify
```
