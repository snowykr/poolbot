# SCRIPTS GUIDE

## OVERVIEW

`scripts` contains operational Python and shell utilities for native dependency provisioning, legacy database migration, and deterministic TTS latency gates.

## WHERE TO LOOK

| Task | Location | Notes |
| --- | --- | --- |
| Native libdave | `install_libdave.sh`, `test_native_dependency_setup.py` | Checksum-pinned prebuilt path plus source-build fallback. |
| Legacy DB migration | `migrate_legacy_db.py`, `test_migrate_legacy_db.py` | Moves old bind-mount PostgreSQL data into the named-volume target. |
| Latency gates | `tts_latency_gate.py`, `tts_latency_harness_verification.py`, `test_tts_latency_harness_verification.py` | Writes `.sisyphus/evidence` artifacts and validates expected gate decisions. |

## CONVENTIONS

- Python script tests use `unittest`; run modules from the repo root so package imports resolve.
- Scripts are wired through `Makefile`; tests assert README, Makefile, Dockerfile, and CI wiring for some flows.
- `install_libdave.sh` installs into `LOCAL_PREFIX` and verifies `pkg-config dave`.
- `LIBDAVE_*_SHA256`, `LIBDAVE_COMMIT`, `GODAVE_INSTALLER_COMMIT`, and `GODAVE_INSTALLER_SHA256` are supply-chain controls. Keep Makefile, Dockerfile, and tests aligned.
- `migrate_legacy_db.py` is conservative by default. `ALLOW_TARGET_OVERWRITE=1` is the explicit escape hatch.
- `tts_latency_harness_verification.py` bootstraps missing current-track candidates before calculating fixed gate expectations.
- JSON artifacts are written with sorted keys and trailing newline by the existing helpers.

## ANTI-PATTERNS

- Do not replace checksum-pinned downloads with floating URLs.
- Do not make migration overwrite behavior implicit. Keep destructive behavior opt-in through env.
- When latency JSON expectations change, update the generator and its `unittest` coverage together.
- Do not run helper scripts from a random working directory unless the script explicitly supports it.

## TESTS

```bash
python -m unittest scripts.test_native_dependency_setup
python -m unittest scripts.test_migrate_legacy_db
python -m unittest scripts.test_tts_latency_harness_verification
make native-deps-verify
make migrate-legacy-db-verify
make tts-latency-verify
```
