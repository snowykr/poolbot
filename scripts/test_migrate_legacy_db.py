from __future__ import annotations

from datetime import datetime, timezone
import io
from contextlib import nullcontext, redirect_stdout
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
from textwrap import dedent
import unittest
from unittest import mock
import uuid

import scripts.migrate_legacy_db as migrate_legacy_db


ROOT = Path(__file__).resolve().parents[1]
CONTRACT_PYTHON = ("contract-python", "--wrapper")
VERIFY_COMMAND = [*CONTRACT_PYTHON, "-m", "unittest"]
VERIFY_SUITES = ["scripts.test_migrate_legacy_db", "scripts.test_migrate_legacy_db_gate_order"]


class MigrateLegacyDBTests(unittest.TestCase):
    def run_make_target(
        self, directory: Path, target: str, *options: str
    ) -> subprocess.CompletedProcess[str]:
        make = shutil.which("make")
        if make is None:
            self.fail("make is required to check the legacy migration targets")
        return subprocess.run(
            [
                str(Path(make).absolute()),
                "--silent",
                "--no-print-directory",
                "-f",
                str(ROOT / "Makefile"),
                f"PYTHON={' '.join(CONTRACT_PYTHON)}",
                *options,
                target,
            ],
            cwd=directory,
            env={"HOME": str(directory), "PATH": str(directory)},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def dry_run_make_target(self, target: str, *variables: str) -> tuple[str, list[str]]:
        with tempfile.TemporaryDirectory() as tmpdir:
            directory = Path(tmpdir)
            # A same-named file must not prevent an operational target from running.
            (directory / target).touch()
            # Even under -n make may execute forced or recursive recipes.
            result = self.run_make_target(directory, target, "--dry-run", "SHELL=/dev/null", *variables)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        commands = []
        for line in result.stdout.splitlines():
            tokens = shlex.split(line)
            if tokens and tokens[0] != "echo":
                commands.append((line, tokens))
        self.assertEqual(len(commands), 1, result.stdout)
        return commands[0]

    def test_make_migrate_legacy_db_selects_migration_with_safe_defaults_and_overrides(self) -> None:
        paths = ("BACKUP_DIR=fixture backup", "LEGACY_DATA_DIR=fixture legacy")
        defaults = ("START_AFTER_MIGRATE=0", "ALLOW_TARGET_OVERWRITE=0")
        overrides = ("START_AFTER_MIGRATE=fixture-start", "ALLOW_TARGET_OVERWRITE=fixture-overwrite")
        for variables, flags in (((), defaults), (overrides, overrides)):
            with self.subTest(variables=variables):
                line, command = self.dry_run_make_target("migrate-legacy-db", *paths, *variables)
                self.assertEqual(command[-3:], [*CONTRACT_PYTHON, "scripts/migrate_legacy_db.py"])
                assignments = command[:-3]
                self.assertCountEqual(assignments, (*paths, *flags))

                # shlex removes quotes and escapes; the shell only treats a word as
                # an assignment if its leading NAME= is literal.
                source = io.StringIO(line)
                lexer = shlex.shlex(source, posix=True)
                lexer.whitespace_split = True
                lexer.commenters = ""
                for assignment in assignments:
                    prefix = assignment.partition("=")[0] + "="
                    remaining = line[source.tell():].lstrip(" \t")
                    self.assertTrue(
                        remaining.startswith(prefix), f"expected literal {prefix} in {line!r}"
                    )
                    lexer.get_token()

    def test_make_migrate_legacy_db_verify_selects_both_unittest_suites(self) -> None:
        _, command = self.dry_run_make_target("migrate-legacy-db-verify")
        self.assertEqual(command[:4], VERIFY_COMMAND)
        self.assertCountEqual(command[4:], VERIFY_SUITES)

    def test_make_migrate_legacy_db_verify_propagates_unittest_failure(self) -> None:
        marker = "contract-unittest-failed"
        with tempfile.TemporaryDirectory() as tmpdir:
            directory = Path(tmpdir)
            # A fixture executable works with GNU Make 3.81, which lacks .SHELLFLAGS.
            (directory / "contract-shell-python").symlink_to(sys.executable)
            shell = directory / "contract-shell"
            shell.write_text(
                "#!/usr/bin/env -S contract-shell-python -I -S -B\n"
                + dedent(f"""\
                    import shlex
                    import sys

                    # Treat make's -c argument only as data; never dispatch it.
                    command = []
                    if len(sys.argv) == 3 and sys.argv[1] == "-c":
                        try:
                            command = shlex.split(sys.argv[2])
                        except ValueError:
                            pass
                    if len(command) == 2 and command[0] == "echo":
                        raise SystemExit(0)
                    expected_command = {VERIFY_COMMAND!r}
                    expected_suites = {sorted(VERIFY_SUITES)!r}
                    if command[:4] == expected_command and sorted(command[4:]) == expected_suites:
                        print({marker!r})
                        raise SystemExit(23)
                    print(f"unexpected fixture shell arguments: {{sys.argv[1:]!r}}")
                    raise SystemExit(97)
                    """),
                encoding="utf-8",
            )
            shell.chmod(0o700)
            result = self.run_make_target(
                directory, "migrate-legacy-db-verify", f"SHELL=./{shell.name}"
            )
        diagnostics = result.stdout + result.stderr
        self.assertEqual(result.stdout.splitlines(), [marker], diagnostics)
        self.assertGreater(result.returncode, 0, diagnostics)

    def test_load_dotenv_reads_simple_assignments(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            env_path = Path(tmpdir) / ".env"
            env_path.write_text(
                "DATABASE_USER=poolbot\nDATABASE_PASSWORD=secret\n# ignored\nDATABASE_NAME=main\n",
                encoding="utf-8",
            )

            loaded = migrate_legacy_db.load_dotenv(env_path)

        self.assertEqual(
            {
                "DATABASE_USER": "poolbot",
                "DATABASE_PASSWORD": "secret",
                "DATABASE_NAME": "main",
            },
            loaded,
        )

    def test_ensure_host_dependencies_rejects_missing_docker_compose(self) -> None:
        with (
            mock.patch.object(migrate_legacy_db, "command_exists", return_value=True),
            mock.patch.object(migrate_legacy_db, "docker_compose_available", return_value=False),
        ):
            with self.assertRaisesRegex(ValueError, "docker compose"):
                migrate_legacy_db.ensure_host_dependencies()

    def test_ensure_safe_paths_rejects_backup_inside_repo(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "docker-compose.yml").write_text("services:{}\n", encoding="utf-8")
            legacy = root / "legacy"
            legacy.mkdir()
            settings = migrate_legacy_db.RuntimeSettings(
                backup_root=root / "backups",
                legacy_data_dir=legacy,
                start_after_migrate=False,
                allow_target_overwrite=False,
                project_dir=root,
                db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
                source_db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
            )

            with self.assertRaisesRegex(ValueError, "outside the repository root"):
                migrate_legacy_db.ensure_safe_paths(settings)

    def test_ensure_legacy_data_dir_defers_pg_version_permission_errors(self) -> None:
        original_exists = migrate_legacy_db.Path.exists

        def fake_exists(path: Path) -> bool:
            if path.name == "PG_VERSION":
                raise PermissionError("permission denied")
            return original_exists(path)

        with tempfile.TemporaryDirectory() as tmpdir:
            legacy_dir = Path(tmpdir) / "legacy-data"
            legacy_dir.mkdir()
            with mock.patch.object(migrate_legacy_db.Path, "exists", fake_exists):
                migrate_legacy_db.ensure_legacy_data_dir(legacy_dir)

    def test_source_container_requires_matching_bind_mount(self) -> None:
        legacy = Path("/srv/poolbot/data/postgres")
        payload = {
            "Id": "abc123",
            "Name": "/poolbot_postgresql",
            "State": {"Running": True},
            "Mounts": [
                {
                    "Type": "volume",
                    "Source": "poolbot_postgres_data",
                    "Destination": "/var/lib/postgresql/data",
                }
            ],
        }

        self.assertIsNone(migrate_legacy_db.source_container_from_inspect(payload, legacy))

    def test_source_container_requires_postgres_data_bind_destination(self) -> None:
        legacy = Path("/srv/poolbot/data/postgres")
        payload = {
            "Id": "abc123",
            "Name": "/poolbot_postgresql",
            "State": {"Running": True},
            "Mounts": [
                {
                    "Type": "bind",
                    "Source": str(legacy),
                    "Destination": "/srv/elsewhere",
                }
            ],
        }

        self.assertIsNone(migrate_legacy_db.source_container_from_inspect(payload, legacy))

    def test_plan_target_action_requires_explicit_override_for_mismatched_non_empty_target(self) -> None:
        source_report = {
            "tables": ["public.channels"],
            "row_counts": {"public.channels": 2},
            "schema_migrations": [1, 2],
            "sequences": {"public.channels_id_seq": {"last_value": 2, "is_called": True}},
        }
        target_report = {
            "tables": ["public.channels"],
            "row_counts": {"public.channels": 9},
            "schema_migrations": [1, 2],
            "sequences": {"public.channels_id_seq": {"last_value": 9, "is_called": True}},
        }

        with self.assertRaisesRegex(ValueError, "ALLOW_TARGET_OVERWRITE=1"):
            migrate_legacy_db.plan_target_action(source_report, target_report, False)

        self.assertEqual(
            "reset-and-restore",
            migrate_legacy_db.plan_target_action(source_report, target_report, True),
        )

    def test_plan_target_action_returns_noop_for_matching_reports(self) -> None:
        report = {
            "tables": ["public.channels"],
            "row_counts": {"public.channels": 2},
            "schema_migrations": [1, 2],
            "sequences": {"public.channels_id_seq": {"last_value": 2, "is_called": True}},
        }
        self.assertEqual("noop", migrate_legacy_db.plan_target_action(report, report, False))

    def test_plan_target_action_rejects_noop_when_sequence_state_differs(self) -> None:
        source_report = {
            "tables": ["public.channels"],
            "row_counts": {"public.channels": 2},
            "schema_migrations": [1, 2],
            "sequences": {"public.channels_id_seq": {"last_value": 10, "is_called": True}},
        }
        target_report = {
            "tables": ["public.channels"],
            "row_counts": {"public.channels": 2},
            "schema_migrations": [1, 2],
            "sequences": {"public.channels_id_seq": {"last_value": 2, "is_called": True}},
        }

        with self.assertRaisesRegex(ValueError, "ALLOW_TARGET_OVERWRITE=1"):
            migrate_legacy_db.plan_target_action(source_report, target_report, False)

    def test_plan_target_action_treats_only_empty_schema_migrations_table_as_empty_target(self) -> None:
        source_report = {
            "tables": ["public.channels"],
            "row_counts": {"public.channels": 2},
            "schema_migrations": [],
            "sequences": {},
            "content_fingerprints": {"public.channels": "source-fingerprint"},
        }
        target_report = {
            "tables": ["public.schema_migrations"],
            "row_counts": {"public.schema_migrations": 0},
            "schema_migrations": [],
            "sequences": {},
            "content_fingerprints": {"public.schema_migrations": "empty"},
        }

        self.assertEqual(
            "restore",
            migrate_legacy_db.plan_target_action(source_report, target_report, False),
        )

    def test_reports_match_ignores_only_empty_schema_migrations_table_presence(self) -> None:
        source_report = {
            "tables": [],
            "row_counts": {},
            "schema_migrations": [],
            "sequences": {},
            "content_fingerprints": {},
            "schema_fingerprint": "empty-schema-fingerprint",
        }
        target_report = {
            "tables": ["public.schema_migrations"],
            "row_counts": {"public.schema_migrations": 0},
            "schema_migrations": [],
            "sequences": {},
            "content_fingerprints": {"public.schema_migrations": "empty"},
            "schema_fingerprint": "empty-schema-fingerprint",
        }

        self.assertTrue(migrate_legacy_db.reports_match(source_report, target_report))

    def test_schema_fingerprint_sql_ignores_empty_schema_migrations_table(self) -> None:
        self.assertIn("query_to_xml(", migrate_legacy_db.SOURCE_SCHEMA_FINGERPRINT_SQL)
        self.assertIn("SELECT EXISTS (SELECT 1 FROM public.schema_migrations LIMIT 1) AS present", migrate_legacy_db.SOURCE_SCHEMA_FINGERPRINT_SQL)
        self.assertIn("cls.relname = 'schema_migrations'", migrate_legacy_db.SOURCE_SCHEMA_FINGERPRINT_SQL)

    def test_schema_fingerprint_sql_includes_public_triggers_and_functions(self) -> None:
        sql = migrate_legacy_db.SOURCE_SCHEMA_FINGERPRINT_SQL

        self.assertIn("pg_trigger AS trig", sql)
        self.assertIn("NOT trig.tgisinternal", sql)
        self.assertIn("pg_get_triggerdef(trig.oid, true)", sql)
        self.assertIn("pg_proc AS proc", sql)
        self.assertIn("pg_get_function_identity_arguments(proc.oid)", sql)
        self.assertIn("pg_get_functiondef(proc.oid)", sql)
        self.assertIn("proc.prokind IN ('f', 'p')", sql)
        self.assertIn("WHERE ns.nspname = 'public'", sql)

    def test_schema_fingerprint_sql_includes_extended_public_schema_objects(self) -> None:
        sql = migrate_legacy_db.SOURCE_SCHEMA_FINGERPRINT_SQL

        self.assertIn("cls.relkind IN ('v', 'm')", sql)
        self.assertIn("pg_sequence AS seq", sql)
        self.assertIn("seq.seqstart", sql)
        self.assertIn("seq.seqincrement", sql)
        self.assertIn("owned_by=%s", sql)
        self.assertIn("pg_type AS typ", sql)
        self.assertIn("typ.typtype IN ('c', 'd', 'e', 'r', 'm')", sql)
        self.assertIn("pg_enum AS enum", sql)
        self.assertIn("pg_range AS rng", sql)
        self.assertIn("pg_policy AS pol", sql)
        self.assertIn("cls.relrowsecurity", sql)
        self.assertIn("cls.relforcerowsecurity", sql)
        self.assertIn("pg_extension AS ext", sql)

    def test_schema_fingerprint_sql_excludes_privileges_omitted_by_dump_restore(self) -> None:
        sql = migrate_legacy_db.SOURCE_SCHEMA_FINGERPRINT_SQL

        self.assertNotIn("acl=", sql)
        self.assertNotIn("nspacl", sql)
        self.assertNotIn("relacl", sql)
        self.assertNotIn("typacl", sql)
        self.assertNotIn("proacl", sql)
        self.assertNotIn("pg_default_acl", sql)

    def test_logical_backup_and_restore_omit_privileges_by_policy(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot")

        with tempfile.TemporaryDirectory() as tmpdir:
            dump_path = Path(tmpdir) / "poolbot-legacy.dump"
            dump_path.write_bytes(b"dump-bytes")

            with mock.patch.object(migrate_legacy_db, "run_postgres_client_file") as run_client:
                migrate_legacy_db.create_logical_backup("source", db, dump_path)
                migrate_legacy_db.restore_logical_backup("target", db, dump_path, lambda _statuses: nullcontext())

        backup_args = run_client.call_args_list[0].args[3]
        restore_args = run_client.call_args_list[1].args[3]
        self.assertIn("--no-privileges", backup_args)
        self.assertIn("--no-privileges", restore_args)
        self.assertNotIn("acl=", migrate_legacy_db.SOURCE_SCHEMA_FINGERPRINT_SQL)

    def test_plan_target_action_rejects_noop_when_schema_fingerprint_differs(self) -> None:
        source_report = {
            "tables": ["public.tts_user_voices"],
            "row_counts": {"public.tts_user_voices": 1},
            "schema_migrations": [1, 2],
            "sequences": {},
            "content_fingerprints": {"public.tts_user_voices": "same-content"},
            "schema_fingerprint": "with-trigger-and-function",
        }
        target_report = {
            "tables": ["public.tts_user_voices"],
            "row_counts": {"public.tts_user_voices": 1},
            "schema_migrations": [1, 2],
            "sequences": {},
            "content_fingerprints": {"public.tts_user_voices": "same-content"},
            "schema_fingerprint": "missing-trigger-or-function",
        }

        with self.assertRaisesRegex(ValueError, "ALLOW_TARGET_OVERWRITE=1"):
            migrate_legacy_db.plan_target_action(source_report, target_report, False)

    def test_plan_target_action_rejects_noop_when_content_fingerprint_differs(self) -> None:
        source_report = {
            "tables": ["public.channels"],
            "row_counts": {"public.channels": 2},
            "schema_migrations": [1, 2],
            "sequences": {"public.channels_id_seq": {"last_value": 2, "is_called": True}},
            "content_fingerprints": {"public.channels": "source-fingerprint"},
        }
        target_report = {
            "tables": ["public.channels"],
            "row_counts": {"public.channels": 2},
            "schema_migrations": [1, 2],
            "sequences": {"public.channels_id_seq": {"last_value": 2, "is_called": True}},
            "content_fingerprints": {"public.channels": "target-fingerprint"},
        }

        with self.assertRaisesRegex(ValueError, "ALLOW_TARGET_OVERWRITE=1"):
            migrate_legacy_db.plan_target_action(source_report, target_report, False)

    def test_postgres_client_command_runs_as_postgres_os_user_but_poolbot_db_role(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot")

        command = migrate_legacy_db.postgres_client_command(
            "poolbot_postgresql",
            db,
            "psql",
            ["-X", "-c", "SELECT 1"],
            pgpass_path="/tmp/pgpass",
        )

        self.assertEqual(
            [
                "docker",
                "exec",
                "-e",
                "PGPASSFILE=/tmp/pgpass",
                "-u",
                "postgres",
                "poolbot_postgresql",
                "psql",
                "-U",
                "poolbot",
                "-d",
                "poolbot",
                "-X",
                "-c",
                "SELECT 1",
            ],
            command,
        )

    def test_postgres_client_command_uses_pgpass_path_without_password_argv(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("legacy_user", "legacy_secret", "legacy_db")

        command = migrate_legacy_db.postgres_client_command(
            "poolbot_legacy_migration_source",
            db,
            "pg_dump",
            ["-Fc"],
            pgpass_path="/tmp/pgpass",
        )

        self.assertIn("-e", command)
        self.assertIn("PGPASSFILE=/tmp/pgpass", command)
        self.assertNotIn("legacy_secret", " ".join(command))
        self.assertLess(command.index("PGPASSFILE=/tmp/pgpass"), command.index("poolbot_legacy_migration_source"))

    def test_pgpass_content_escapes_reserved_characters(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("legacy:user", r"legacy\\secret:pw", "legacy:db")

        self.assertEqual(
            r"*:*:legacy\:db:legacy\:user:legacy\\\\secret\:pw" + "\n",
            migrate_legacy_db.pgpass_content(db),
        )

    def test_install_container_pgpass_writes_secret_on_stdin_not_argv(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("legacy_user", "legacy_secret", "legacy_db")

        with mock.patch.object(migrate_legacy_db.subprocess, "run") as subprocess_run:
            migrate_legacy_db.install_container_pgpass(
                "poolbot_legacy_migration_source", db, "/tmp/pgpass"
            )

        command = subprocess_run.call_args.args[0]
        kwargs = subprocess_run.call_args.kwargs
        self.assertNotIn("legacy_secret", " ".join(command))
        self.assertIn("-i", command)
        self.assertEqual("*:*:legacy_db:legacy_user:legacy_secret\n", kwargs["input"])

    def test_resolve_source_db_config_prefers_source_container_postgres_env(self) -> None:
        inspect_payload = {
            "Config": {
                "Env": [
                    "POSTGRES_USER=legacy_user",
                    "POSTGRES_PASSWORD=legacy_secret",
                    "POSTGRES_DB=legacy_db",
                ]
            }
        }

        source_db = migrate_legacy_db.resolve_source_db_config(
            inspect_payload,
            migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
        )

        self.assertEqual("legacy_user", source_db.user)
        self.assertEqual("legacy_secret", source_db.password)
        self.assertEqual("legacy_db", source_db.name)

    def test_resolve_source_db_config_defaults_postgres_db_to_postgres_user_when_missing(self) -> None:
        inspect_payload = {
            "Config": {
                "Env": [
                    "POSTGRES_USER=legacy_user",
                    "POSTGRES_PASSWORD=legacy_secret",
                ]
            }
        }

        source_db = migrate_legacy_db.resolve_source_db_config(
            inspect_payload,
            migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
        )

        self.assertEqual("legacy_user", source_db.user)
        self.assertEqual("legacy_secret", source_db.password)
        self.assertEqual("legacy_user", source_db.name)

    def test_resolve_source_container_uses_running_container_without_local_legacy_dir(self) -> None:
        settings = migrate_legacy_db.RuntimeSettings(
            backup_root=ROOT.parent / "poolbot-backups",
            legacy_data_dir=Path("/tmp/nonexistent-legacy-dir"),
            start_after_migrate=False,
            allow_target_overwrite=False,
            project_dir=ROOT,
            db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
            source_db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
        )
        inspect_payload = {
            "Id": "abc123",
            "Name": "/poolbot_postgresql",
            "State": {"Running": True},
            "Mounts": [
                {
                    "Type": "bind",
                    "Source": "/tmp/nonexistent-legacy-dir",
                    "Destination": "/var/lib/postgresql/data",
                }
            ],
            "Config": {"Env": ["POSTGRES_USER=legacy_user", "POSTGRES_DB=legacy_db"]},
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            workspace = Path(tmpdir) / "artifacts"
            with mock.patch.object(migrate_legacy_db, "inspect_container", return_value=inspect_payload):
                container, source_db, source_mode = migrate_legacy_db.resolve_source_container(
                    settings, workspace
                )

        self.assertEqual("running-container", source_mode)
        self.assertEqual("poolbot_postgresql", container.name)
        self.assertEqual("legacy_user", source_db.user)
        self.assertEqual("legacy_db", source_db.name)

    def test_resolve_source_container_snapshot_mode_uses_stopped_matching_container_env(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            legacy_dir = root / "legacy-data"
            legacy_dir.mkdir()
            (legacy_dir / "PG_VERSION").write_text("16\n", encoding="utf-8")
            workspace = root / "artifacts"
            workspace.mkdir()
            snapshot_dir = root / "snapshot"

            settings = migrate_legacy_db.RuntimeSettings(
                backup_root=root / "backups",
                legacy_data_dir=legacy_dir,
                start_after_migrate=False,
                allow_target_overwrite=False,
                project_dir=ROOT,
                db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
                source_db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
            )
            inspect_payload = {
                "Id": "stopped-legacy",
                "Name": "/poolbot_postgresql",
                "State": {"Running": False},
                "Mounts": [
                    {
                        "Type": "bind",
                        "Source": str(legacy_dir),
                        "Destination": "/var/lib/postgresql/data",
                    }
                ],
                "Config": {
                    "Env": [
                        "POSTGRES_USER=legacy_user",
                        "POSTGRES_PASSWORD=legacy_secret",
                    ]
                },
            }
            temporary_container = migrate_legacy_db.SourceContainer(
                id="tmp-src",
                name=migrate_legacy_db.TEMP_SOURCE_CONTAINER_NAME,
                mount_source=snapshot_dir,
                mount_destination="/var/lib/postgresql/data",
            )

            with (
                mock.patch.object(migrate_legacy_db, "inspect_container", return_value=inspect_payload),
                mock.patch.object(migrate_legacy_db, "copy_legacy_snapshot", return_value=snapshot_dir) as copy_legacy_snapshot,
                mock.patch.object(
                    migrate_legacy_db,
                    "start_temporary_source_container",
                    return_value=temporary_container,
                ) as start_temporary_source_container,
            ):
                container, source_db, source_mode = migrate_legacy_db.resolve_source_container(
                    settings, workspace
                )

        self.assertEqual("snapshot-container", source_mode)
        self.assertEqual(temporary_container, container)
        self.assertEqual("legacy_user", source_db.user)
        self.assertEqual("legacy_secret", source_db.password)
        self.assertEqual("legacy_user", source_db.name)
        copy_legacy_snapshot.assert_called_once_with(legacy_dir, workspace, "postgres:16-alpine")
        start_temporary_source_container.assert_called_once_with(snapshot_dir, "postgres:16-alpine")

    def test_copy_legacy_snapshot_uses_docker_root_assisted_copy(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            legacy_dir = root / "legacy-data"
            workspace = root / "artifacts"
            legacy_dir.mkdir()
            workspace.mkdir()

            with mock.patch.object(migrate_legacy_db, "run_command") as run_command:
                snapshot_dir = migrate_legacy_db.copy_legacy_snapshot(
                    legacy_dir, workspace, "postgres:16-alpine"
                )

        command = run_command.call_args.args[0]
        self.assertEqual(workspace / "legacy-data-snapshot", snapshot_dir)
        self.assertIn("docker", command)
        self.assertIn("run", command)
        self.assertIn("-u", command)
        self.assertIn("0:0", command)
        self.assertIn(f"{legacy_dir}:/legacy:ro", command)
        self.assertIn(f"{workspace}:/workspace", command)
        command_text = "\n".join(command)
        self.assertIn("cp -a /legacy/.", command_text)
        self.assertIn("chown -R postgres:postgres", command_text)

    def test_copy_legacy_snapshot_failure_has_guidance_for_rootless_or_permissions(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            legacy_dir = root / "legacy-data"
            workspace = root / "artifacts"
            legacy_dir.mkdir()
            workspace.mkdir()

            with mock.patch.object(
                migrate_legacy_db,
                "run_command",
                side_effect=subprocess.CalledProcessError(1, ["docker"]),
            ):
                with self.assertRaisesRegex(ValueError, "Docker root assistance"):
                    migrate_legacy_db.copy_legacy_snapshot(
                        legacy_dir, workspace, "postgres:16-alpine"
                    )

    def test_read_legacy_pg_version_falls_back_to_docker_root_assistance(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            legacy_dir = Path(tmpdir) / "legacy-data"
            legacy_dir.mkdir()

            completed = subprocess.CompletedProcess(
                ["docker", "run"],
                0,
                stdout="16\n",
                stderr="",
            )
            with (
                mock.patch.object(
                    migrate_legacy_db.Path,
                    "read_text",
                    side_effect=PermissionError("permission denied"),
                ),
                mock.patch.object(
                    migrate_legacy_db,
                    "run_command",
                    return_value=completed,
                ) as run_command,
            ):
                version = migrate_legacy_db.read_legacy_pg_version(legacy_dir)

        self.assertEqual("16", version)
        command = run_command.call_args.args[0]
        self.assertIn("-u", command)
        self.assertIn("0:0", command)
        self.assertIn(f"{legacy_dir}:/legacy:ro", command)
        self.assertIn("cat /legacy/PG_VERSION", command)

    def test_start_temporary_source_container_cleans_up_when_snapshot_postgres_never_becomes_ready(self) -> None:
        snapshot_dir = ROOT / "data" / "postgres"

        with (
            mock.patch.object(migrate_legacy_db, "remove_container_if_present") as remove_container,
            mock.patch.object(migrate_legacy_db, "run_command"),
            mock.patch.object(
                migrate_legacy_db,
                "wait_for_postgres_server",
                side_effect=ValueError("did not become ready"),
            ),
        ):
            with self.assertRaisesRegex(ValueError, "did not become ready"):
                migrate_legacy_db.start_temporary_source_container(snapshot_dir, "postgres:16-alpine")

        self.assertEqual(
            [
                mock.call(migrate_legacy_db.TEMP_SOURCE_CONTAINER_NAME),
                mock.call(migrate_legacy_db.TEMP_SOURCE_CONTAINER_NAME),
            ],
            remove_container.call_args_list,
        )

    def test_start_temporary_source_container_cleans_up_when_started_container_disappears_before_inspect(self) -> None:
        snapshot_dir = ROOT / "data" / "postgres"

        with (
            mock.patch.object(migrate_legacy_db, "remove_container_if_present") as remove_container,
            mock.patch.object(migrate_legacy_db, "run_command"),
            mock.patch.object(migrate_legacy_db, "wait_for_postgres_server"),
            mock.patch.object(migrate_legacy_db, "inspect_container", return_value=None),
        ):
            with self.assertRaisesRegex(ValueError, "failed to start"):
                migrate_legacy_db.start_temporary_source_container(snapshot_dir, "postgres:16-alpine")

        self.assertEqual(
            [
                mock.call(migrate_legacy_db.TEMP_SOURCE_CONTAINER_NAME),
                mock.call(migrate_legacy_db.TEMP_SOURCE_CONTAINER_NAME),
            ],
            remove_container.call_args_list,
        )

    def test_schema_migration_version_exists_skips_version_query_when_schema_migrations_is_absent(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot")
        calls: list[str] = []

        def fake_psql_scalar(_container: str, _db: migrate_legacy_db.DatabaseConfig, sql: str) -> str:
            calls.append(sql)
            if "to_regclass" in sql:
                return "f"
            self.fail("version query should not run when schema_migrations is absent")

        with mock.patch.object(migrate_legacy_db, "psql_scalar", side_effect=fake_psql_scalar):
            self.assertFalse(
                migrate_legacy_db.schema_migration_version_exists("poolbot_postgresql", db, 21)
            )

        self.assertEqual(1, len(calls))
        self.assertIn("to_regclass", calls[0])

    def test_assert_runtime_migration_compatibility_treats_missing_schema_migrations_as_empty(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot")

        def fake_schema_migration_version_exists(
            _container: str, _db: migrate_legacy_db.DatabaseConfig, _version: int
        ) -> bool:
            return False

        with mock.patch.object(
            migrate_legacy_db,
            "schema_migration_version_exists",
            side_effect=fake_schema_migration_version_exists,
        ), mock.patch.object(migrate_legacy_db, "psql_scalar", return_value="f"):
            migrate_legacy_db.assert_runtime_migration_compatibility("poolbot_postgresql", db)

    def test_assert_runtime_migration_compatibility_rejects_incomplete_music_channels_schema(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot")

        required_columns = (
            "id",
            "guild_id",
            "channel_id",
            "config_generation",
            "enabled",
            "created_at",
            "updated_at",
        )

        for missing_column in required_columns:
            with self.subTest(missing_column=missing_column):
                def fake_schema_migration_version_exists(
                    _container: str, _db: migrate_legacy_db.DatabaseConfig, version: int
                ) -> bool:
                    return version == 21

                def fake_psql_bool(
                    _container: str, _db: migrate_legacy_db.DatabaseConfig, sql: str
                ) -> bool:
                    if "information_schema.tables" in sql:
                        return "music_channels" in sql
                    if "information_schema.columns" in sql:
                        return f"column_name = '{missing_column}'" not in sql
                    return False

                with mock.patch.object(
                    migrate_legacy_db,
                    "schema_migration_version_exists",
                    side_effect=fake_schema_migration_version_exists,
                ), mock.patch.object(migrate_legacy_db, "psql_bool", side_effect=fake_psql_bool):
                    with self.assertRaisesRegex(ValueError, "current music_channels schema"):
                        migrate_legacy_db.assert_runtime_migration_compatibility(
                            "poolbot_postgresql", db
                        )

    def test_capture_schema_migrations_skips_query_when_table_is_absent(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot")
        calls: list[str] = []

        def fake_psql_scalar(_container: str, _db: migrate_legacy_db.DatabaseConfig, sql: str) -> str:
            calls.append(sql)
            if "to_regclass" in sql:
                return "f"
            self.fail("schema_migrations contents query should not run when table is absent")

        with mock.patch.object(migrate_legacy_db, "psql_scalar", side_effect=fake_psql_scalar):
            self.assertEqual([], migrate_legacy_db.capture_schema_migrations("poolbot_postgresql", db))

        self.assertEqual(1, len(calls))
        self.assertIn("to_regclass", calls[0])

    def test_capture_database_report_includes_schema_fingerprint(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot")

        def fake_psql_json(_container: str, _db: migrate_legacy_db.DatabaseConfig, sql: str):
            if sql == migrate_legacy_db.SOURCE_TABLES_SQL:
                return ["public.channels"]
            if sql == migrate_legacy_db.SOURCE_ROW_COUNTS_SQL:
                return {"public.channels": 2}
            if sql == migrate_legacy_db.SOURCE_SEQUENCES_SQL:
                return {"public.channels_id_seq": {"last_value": 2, "is_called": True}}
            self.fail(f"unexpected SQL: {sql}")

        with (
            mock.patch.object(migrate_legacy_db, "psql_json", side_effect=fake_psql_json),
            mock.patch.object(migrate_legacy_db, "capture_schema_migrations", return_value=[1, 2]),
            mock.patch.object(
                migrate_legacy_db,
                "capture_table_content_fingerprints",
                return_value={"public.channels": "content-fingerprint"},
            ),
            mock.patch.object(migrate_legacy_db, "psql_scalar", return_value="schema-fingerprint") as psql_scalar,
        ):
            report = migrate_legacy_db.capture_database_report("poolbot_postgresql", db)

        self.assertEqual("schema-fingerprint", report["schema_fingerprint"])
        psql_scalar.assert_called_once()

    def test_restore_logical_backup_uses_single_transaction_and_pgpass_without_password_argv(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot")

        with tempfile.TemporaryDirectory() as tmpdir:
            dump_path = Path(tmpdir) / "poolbot-legacy.dump"
            dump_path.write_bytes(b"dump-bytes")

            with mock.patch.object(migrate_legacy_db.subprocess, "run") as subprocess_run:
                migrate_legacy_db.restore_logical_backup("poolbot_postgresql", db, dump_path, lambda _statuses: nullcontext())

        commands = [call.args[0] for call in subprocess_run.call_args_list]
        restore_command = next(command for command in commands if "pg_restore" in command)
        self.assertIn("--single-transaction", restore_command)
        self.assertTrue(any(arg.startswith("PGPASSFILE=") for arg in restore_command))
        self.assertFalse(any("secret" in arg for command in commands for arg in command))
        self.assertTrue(
            any(call.kwargs.get("input") == "*:*:poolbot:poolbot:secret\n" for call in subprocess_run.call_args_list)
        )

    def test_create_logical_backup_uses_pgpass_without_password_argv(self) -> None:
        db = migrate_legacy_db.DatabaseConfig("legacy_user", "legacy_secret", "legacy_db")

        with tempfile.TemporaryDirectory() as tmpdir:
            dump_path = Path(tmpdir) / "poolbot-legacy.dump"

            with mock.patch.object(migrate_legacy_db.subprocess, "run") as subprocess_run:
                migrate_legacy_db.create_logical_backup(
                    "poolbot_legacy_migration_source", db, dump_path
                )

        commands = [call.args[0] for call in subprocess_run.call_args_list]
        backup_command = next(command for command in commands if "pg_dump" in command)
        self.assertTrue(any(arg.startswith("PGPASSFILE=") for arg in backup_command))
        self.assertFalse(any("legacy_secret" in arg for command in commands for arg in command))
        self.assertTrue(
            any(
                call.kwargs.get("input") == "*:*:legacy_db:legacy_user:legacy_secret\n"
                for call in subprocess_run.call_args_list
            )
        )

    def test_backup_workspace_retries_timestamp_uuid_collision(self) -> None:
        fixed_now = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc)
        first_uuid = uuid.UUID("11111111-1111-1111-1111-111111111111")
        second_uuid = uuid.UUID("22222222-2222-2222-2222-222222222222")

        with tempfile.TemporaryDirectory() as tmpdir:
            backup_root = Path(tmpdir)
            colliding_workspace = (
                backup_root / "poolbot-legacy-db-20260102T030405.123456Z-11111111"
            )
            colliding_workspace.mkdir()

            with (
                mock.patch.object(migrate_legacy_db, "datetime") as datetime_mock,
                mock.patch.object(
                    migrate_legacy_db.uuid,
                    "uuid4",
                    side_effect=[first_uuid, second_uuid],
                ),
            ):
                datetime_mock.now.return_value = fixed_now
                workspace = migrate_legacy_db.backup_workspace(backup_root)

            self.assertEqual("poolbot-legacy-db-20260102T030405.123456Z-22222222", workspace.name)
            self.assertTrue(workspace.exists())

    def test_called_process_error_message_includes_captured_output(self) -> None:
        exc = subprocess.CalledProcessError(
            2,
            ["docker", "exec", "poolbot_postgresql", "psql"],
            output="client stdout detail",
            stderr="postgres stderr detail",
        )

        message = migrate_legacy_db.called_process_error_message(exc)

        self.assertIn("returned non-zero exit status 2", message)
        self.assertIn("stderr:\npostgres stderr detail", message)
        self.assertIn("stdout:\nclient stdout detail", message)

    def test_main_reports_os_errors_as_user_facing_failures(self) -> None:
        settings = migrate_legacy_db.RuntimeSettings(
            backup_root=ROOT.parent / "poolbot-backups",
            legacy_data_dir=ROOT / "data" / "postgres",
            start_after_migrate=False,
            allow_target_overwrite=False,
            project_dir=ROOT,
            db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
            source_db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
        )

        with (
            mock.patch.object(migrate_legacy_db, "parse_args", return_value=mock.Mock()),
            mock.patch.object(migrate_legacy_db, "resolve_runtime_settings", return_value=settings),
            mock.patch.object(
                migrate_legacy_db,
                "perform_migration",
                side_effect=FileExistsError("workspace already exists"),
            ),
            mock.patch.object(migrate_legacy_db, "fatal", return_value=1) as fatal,
        ):
            result = migrate_legacy_db.main()

        self.assertEqual(1, result)
        fatal.assert_called_once_with("workspace already exists")

    def test_runtime_compatibility_preflight_documents_go_runtime_owner(self) -> None:
        self.assertEqual(
            "internal/database/database.go",
            migrate_legacy_db.RUNTIME_COMPATIBILITY_OWNER,
        )

    def test_container_lifecycle_boundary_is_logged_before_mutation(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            workspace = Path(tmpdir) / "artifacts"
            with mock.patch.object(migrate_legacy_db, "log") as log:
                migrate_legacy_db.announce_container_lifecycle_boundary(workspace)

        message = log.call_args.args[0]
        self.assertIn("Container lifecycle boundary", message)
        self.assertIn("stopped, removed, and recreated", message)
        self.assertIn(str(workspace), message)

    def test_main_prints_next_step_without_auto_start_by_default(self) -> None:
        result = migrate_legacy_db.MigrationResult(
            workspace=ROOT / ".tmp-migrate-legacy-db-test",
            action="restore",
            started_app_stack=False,
            source_mode="running-container",
        )
        settings = migrate_legacy_db.RuntimeSettings(
            backup_root=ROOT.parent / "poolbot-backups",
            legacy_data_dir=ROOT / "data" / "postgres",
            start_after_migrate=False,
            allow_target_overwrite=False,
            project_dir=ROOT,
            db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
            source_db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
        )
        stdout = io.StringIO()
        with (
            mock.patch.object(migrate_legacy_db, "parse_args", return_value=mock.Mock()),
            mock.patch.object(migrate_legacy_db, "resolve_runtime_settings", return_value=settings),
            mock.patch.object(migrate_legacy_db, "perform_migration", return_value=result),
            redirect_stdout(stdout),
        ):
            result = migrate_legacy_db.main()

        self.assertEqual(0, result)
        output = stdout.getvalue()
        self.assertIn("Next step: make docker-up", output)
        self.assertIn("START_AFTER_MIGRATE=1 make migrate-legacy-db", output)

    def test_perform_migration_starts_stack_on_noop_when_requested(self) -> None:
        settings = migrate_legacy_db.RuntimeSettings(
            backup_root=ROOT.parent / "poolbot-backups",
            legacy_data_dir=ROOT / "data" / "postgres",
            start_after_migrate=True,
            allow_target_overwrite=False,
            project_dir=ROOT,
            db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
            source_db=migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot"),
        )
        source_container = migrate_legacy_db.SourceContainer(
            id="src-1",
            name="poolbot_postgresql",
            mount_source=ROOT / "data" / "postgres",
            mount_destination="/var/lib/postgresql/data",
        )
        report = {
            "tables": ["public.channels"],
            "row_counts": {"public.channels": 2},
            "schema_migrations": [1, 2],
            "sequences": {"public.channels_id_seq": {"last_value": 2, "is_called": True}},
        }
        compose_calls: list[list[str]] = []

        def fake_compose_up(_project_dir: Path, services: list[str]) -> None:
            compose_calls.append(services)

        with tempfile.TemporaryDirectory() as tmpdir:
            workspace = Path(tmpdir) / "artifacts"
            dump_path = workspace / "poolbot-legacy.dump"
            with (
                mock.patch.object(migrate_legacy_db, "ensure_host_dependencies"),
                mock.patch.object(migrate_legacy_db, "ensure_safe_paths"),
                mock.patch.object(migrate_legacy_db, "ensure_legacy_data_dir"),
                mock.patch.object(migrate_legacy_db, "backup_workspace", return_value=workspace),
                mock.patch.object(
                    migrate_legacy_db,
                    "resolve_source_container",
                    return_value=(
                        source_container,
                        migrate_legacy_db.DatabaseConfig("legacy_user", "legacy_secret", "legacy_db"),
                        "running-container",
                    ),
                ),
                mock.patch.object(migrate_legacy_db, "write_json"),
                mock.patch.object(migrate_legacy_db, "stop_container_if_running"),
                mock.patch.object(migrate_legacy_db, "capture_database_report", side_effect=[report, report]),
                mock.patch.object(migrate_legacy_db, "create_logical_backup") as create_backup,
                mock.patch.object(migrate_legacy_db, "sha256_file", return_value="abc123"),
                mock.patch.object(migrate_legacy_db, "write_text"),
                mock.patch.object(migrate_legacy_db, "remove_container_if_present"),
                mock.patch.object(migrate_legacy_db, "compose_up", side_effect=fake_compose_up),
                mock.patch.object(migrate_legacy_db, "wait_for_postgres"),
                mock.patch.object(migrate_legacy_db, "assert_runtime_migration_compatibility"),
            ):
                migration_result = migrate_legacy_db.perform_migration(settings)

        create_backup.assert_called_once_with(
            source_container.name,
            migrate_legacy_db.DatabaseConfig("legacy_user", "legacy_secret", "legacy_db"),
            dump_path,
        )
        self.assertEqual("noop", migration_result.action)
        self.assertTrue(migration_result.started_app_stack)
        self.assertEqual([ ["poolbot_postgresql"], ["poolbot_tts", "poolbot"] ], compose_calls)


if __name__ == "__main__":
    _ = unittest.main()
