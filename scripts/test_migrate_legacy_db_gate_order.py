from __future__ import annotations

from contextlib import contextmanager, redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import signal
import subprocess
import tempfile
from types import FrameType
from typing import Any, Callable, Iterator
import unittest
from unittest import mock

import scripts.migrate_legacy_db as migrate_legacy_db


DATABASE = migrate_legacy_db.CONTAINER_NAME
SNAPSHOT_SOURCE = migrate_legacy_db.TEMP_SOURCE_CONTAINER_NAME
APP_CONTAINERS = migrate_legacy_db.APP_CONTAINER_NAMES
DATA_DIR = migrate_legacy_db.POSTGRES_DATA_DIR
TARGET_DUMP_NAME = "poolbot-target-before-overwrite.dump"
TARGET_POSSIBLY_REPLACED = "the named-volume target database may have been replaced during this run"
PSQL_SCRIPT_ERROR_EXIT_STATUS = 3
SIGTERM_EXIT_STATUS = 143

LEGACY_REPORT = {
    "tables": ["public.channels"],
    "row_counts": {"public.channels": 2},
    "schema_migrations": [1, 2],
    "sequences": {},
    "content_fingerprints": {"public.channels": "legacy"},
    "schema_fingerprint": "schema",
}
DIVERGED_REPORT = {
    **LEGACY_REPORT,
    "row_counts": {"public.channels": 9},
    "content_fingerprints": {"public.channels": "diverged"},
}
EMPTY_REPORT = {
    "tables": [],
    "row_counts": {},
    "schema_migrations": [],
    "sequences": {},
    "content_fingerprints": {},
    "schema_fingerprint": "empty",
}


def running_container(name: str, mounts: list[dict[str, str]]) -> dict[str, Any]:
    return {
        "Id": f"{name}-id",
        "Name": f"/{name}",
        "State": {"Running": True},
        "Mounts": mounts,
        "Config": {"Env": []},
    }


def named_volume_mount() -> dict[str, str]:
    return {"Type": "volume", "Name": "poolbot_postgres_data", "Destination": DATA_DIR}


def legacy_bind_mount(legacy_data_dir: Path) -> dict[str, str]:
    return {"Type": "bind", "Source": str(legacy_data_dir), "Destination": DATA_DIR}


def never(_command: list[str]) -> bool:
    return False


class RecordingDocker:
    def __init__(
        self,
        containers: dict[str, dict[str, Any]],
        *,
        named_volume_report: dict[str, Any],
        restored_report: dict[str, Any] = LEGACY_REPORT,
        failing: Callable[[list[str]], bool] = never,
        failure_status: int = 1,
        interrupted_at: Callable[[list[str]], bool] = never,
        interrupted_after: Callable[[list[str]], bool] = never,
        sigterm_at: Callable[[list[str]], bool] = never,
    ) -> None:
        self.containers = containers
        self.named_volume_report = named_volume_report
        self.restored_report = restored_report
        self.failing = failing
        self.failure_status = failure_status
        self.interrupted_at = interrupted_at
        self.interrupted_after = interrupted_after
        self.sigterm_at = sigterm_at
        self.commands: list[list[str]] = []
        self.dump_targets: dict[str, str] = {}

    def run(self, command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        command = list(command)
        self.commands.append(command)
        if self.sigterm_at(command):
            signal.raise_signal(signal.SIGTERM)
        if self.interrupted_at(command):
            raise KeyboardInterrupt
        if self.failing(command):
            raise subprocess.CalledProcessError(
                self.failure_status, command, output="", stderr="injected failure"
            )
        returncode, stdout = self.respond(command, kwargs)
        if self.interrupted_after(command):
            raise KeyboardInterrupt
        return subprocess.CompletedProcess(command, returncode, stdout=stdout, stderr="")

    def respond(self, command: list[str], kwargs: dict[str, Any]) -> tuple[int, str]:
        arguments = command[1:]
        if command[0] != "docker":
            raise AssertionError(f"unexpected command: {command}")
        if arguments in (["--version"], ["compose", "version"]):
            return 0, ""
        if arguments[0] == "inspect":
            payload = self.containers.get(arguments[1])
            return (1, "") if payload is None else (0, json.dumps([payload]))
        if arguments[0] in ("stop", "start"):
            self.containers[arguments[1]]["State"]["Running"] = arguments[0] == "start"
            return 0, ""
        if arguments[:2] == ["rm", "-f"]:
            del self.containers[arguments[2]]
            return 0, ""
        if arguments[:3] == ["compose", "up", "-d"]:
            for service in arguments[3:]:
                mounts = [named_volume_mount()] if service == DATABASE else []
                self.containers[service] = running_container(service, mounts)
            return 0, ""
        if arguments[:2] == ["run", "--rm"]:
            return 0, ""
        if arguments[:3] == ["run", "-d", "--name"]:
            self.containers[arguments[3]] = running_container(arguments[3], [])
            return 0, ""
        if arguments[0] == "exec":
            return self.exec(arguments, kwargs)
        raise AssertionError(f"unexpected command: {command}")

    def exec(self, arguments: list[str], kwargs: dict[str, Any]) -> tuple[int, str]:
        container, executable, *client_arguments = arguments[arguments.index("-u") + 2 :]
        if not self.containers[container]["State"]["Running"]:
            raise AssertionError(f"exec into stopped container: {arguments}")
        if executable in ("sh", "rm", "pg_isready"):
            return 0, ""
        if executable == "pg_dump":
            kwargs["stdout"].write(f"dump of {container}".encode())
            self.dump_targets[container] = kwargs["stdout"].name
            return 0, ""
        if executable == "pg_restore" and "-d" not in client_arguments:
            return 0, ""
        if executable in ("pg_restore", "psql") and container == DATABASE:
            if executable == "pg_restore" or "-f" in client_arguments:
                self.named_volume_report = self.restored_report
            return 0, ""
        raise AssertionError(f"unexpected exec: {arguments}")

    def capture_report(self, container: str, _db: migrate_legacy_db.DatabaseConfig) -> dict[str, Any]:
        mounts = self.containers[container]["Mounts"]
        if container == DATABASE and mounts == [named_volume_mount()]:
            return self.named_volume_report
        return LEGACY_REPORT

    def lifecycle(self, since: int = 0) -> list[tuple[str, ...]]:
        events: list[tuple[str, ...]] = []
        for command in self.commands[since:]:
            arguments = command[1:]
            if arguments[0] in ("stop", "start"):
                events.append((arguments[0], arguments[1]))
            elif arguments[:2] == ["rm", "-f"]:
                events.append(("rm", arguments[2]))
            elif arguments[:3] == ["compose", "up", "-d"]:
                events.append(("compose-up", *arguments[3:]))
        return [event for event in events if SNAPSHOT_SOURCE not in event]

    def index_of(self, predicate: Callable[[list[str]], bool]) -> int:
        return next(index for index, command in enumerate(self.commands) if predicate(command))


def runs(executable: str, *required: str) -> Callable[[list[str]], bool]:
    def predicate(command: list[str]) -> bool:
        return executable in command and all(argument in command for argument in required)

    return predicate


def resets_target(command: list[str]) -> bool:
    return any("DROP SCHEMA" in argument for argument in command)


def only_first(predicate: Callable[[list[str]], bool]) -> Callable[[list[str]], bool]:
    matched = False

    def first_match(command: list[str]) -> bool:
        nonlocal matched
        if matched or not predicate(command):
            return False
        matched = True
        return True

    return first_match


class UnhandledSigterm(BaseException):
    pass


def fail_on_unhandled_sigterm(_signum: int, _frame: FrameType | None) -> None:
    raise UnhandledSigterm


class MigrateLegacyDBGateOrderTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        self.legacy_data_dir = root / "legacy"
        self.legacy_data_dir.mkdir()
        (self.legacy_data_dir / "PG_VERSION").write_text("16\n", encoding="utf-8")
        self.project_dir = root / "project"
        self.project_dir.mkdir()
        (self.project_dir / "docker-compose.yml").write_text("services: {}\n", encoding="utf-8")
        self.backup_root = root / "backups"

    def settings(self, *, allow_target_overwrite: bool) -> migrate_legacy_db.RuntimeSettings:
        db = migrate_legacy_db.DatabaseConfig("poolbot", "secret", "poolbot")
        return migrate_legacy_db.RuntimeSettings(
            backup_root=self.backup_root,
            legacy_data_dir=self.legacy_data_dir,
            start_after_migrate=False,
            allow_target_overwrite=allow_target_overwrite,
            project_dir=self.project_dir,
            db=db,
            source_db=db,
        )

    def already_migrated_host(self) -> dict[str, dict[str, Any]]:
        return {
            DATABASE: running_container(DATABASE, [named_volume_mount()]),
            **{name: running_container(name, []) for name in APP_CONTAINERS},
        }

    def legacy_host(self) -> dict[str, dict[str, Any]]:
        return {
            DATABASE: running_container(DATABASE, [legacy_bind_mount(self.legacy_data_dir)]),
            **{name: running_container(name, []) for name in APP_CONTAINERS},
        }

    def migrate(
        self,
        docker: RecordingDocker,
        *,
        allow_target_overwrite: bool,
        compatibility_error: Exception | None = None,
    ) -> tuple[migrate_legacy_db.MigrationResult | None, BaseException | None, str]:
        output = io.StringIO()
        result: migrate_legacy_db.MigrationResult | None = None
        error: BaseException | None = None
        with self.docker_replaced_by(docker, compatibility_error), redirect_stdout(output):
            try:
                result = migrate_legacy_db.perform_migration(
                    self.settings(allow_target_overwrite=allow_target_overwrite)
                )
            except (ValueError, subprocess.CalledProcessError, KeyboardInterrupt) as exc:
                error = exc
        return result, error, output.getvalue()

    @contextmanager
    def docker_replaced_by(
        self, docker: RecordingDocker, compatibility_error: Exception | None = None
    ) -> Iterator[None]:
        with (
            mock.patch.object(migrate_legacy_db.subprocess, "run", side_effect=docker.run),
            mock.patch.object(
                migrate_legacy_db, "capture_database_report", side_effect=docker.capture_report
            ),
            mock.patch.object(
                migrate_legacy_db,
                "assert_runtime_migration_compatibility",
                side_effect=compatibility_error,
            ),
        ):
            yield

    def run_main(self, docker: RecordingDocker, *, allow_target_overwrite: bool) -> tuple[int, str]:
        output = io.StringIO()
        with (
            self.docker_replaced_by(docker),
            mock.patch.object(migrate_legacy_db, "parse_args", return_value=mock.Mock()),
            mock.patch.object(
                migrate_legacy_db,
                "resolve_runtime_settings",
                return_value=self.settings(allow_target_overwrite=allow_target_overwrite),
            ),
            redirect_stdout(output),
            redirect_stderr(output),
        ):
            exit_status = migrate_legacy_db.main()
        return exit_status, output.getvalue()

    def test_already_migrated_host_is_refused_before_anything_is_stopped(self) -> None:
        docker = RecordingDocker(self.already_migrated_host(), named_volume_report=DIVERGED_REPORT)

        _, error, _ = self.migrate(docker, allow_target_overwrite=False)

        self.assertIsInstance(error, ValueError)
        self.assertIn("ALLOW_TARGET_OVERWRITE=1", str(error))
        self.assertEqual([], docker.lifecycle())
        self.assertTrue(
            all(docker.containers[name]["State"]["Running"] for name in (DATABASE, *APP_CONTAINERS))
        )

    def test_runtime_incompatible_legacy_source_is_refused_before_anything_is_stopped(self) -> None:
        docker = RecordingDocker(self.legacy_host(), named_volume_report=EMPTY_REPORT)

        _, error, _ = self.migrate(
            docker,
            allow_target_overwrite=False,
            compatibility_error=ValueError("legacy source fails runtime compatibility"),
        )

        self.assertIsInstance(error, ValueError)
        self.assertEqual([], docker.lifecycle())
        self.assertTrue(
            all(docker.containers[name]["State"]["Running"] for name in (DATABASE, *APP_CONTAINERS))
        )

    def test_failure_after_stop_restarts_the_containers_this_run_stopped(self) -> None:
        cases = (
            (
                "source dump fails before any container is removed",
                runs("pg_dump", SNAPSHOT_SOURCE),
                1,
                APP_CONTAINERS,
                [("start", name) for name in APP_CONTAINERS],
            ),
            (
                "only the container that was running is restarted",
                runs("pg_dump", SNAPSHOT_SOURCE),
                1,
                ("poolbot_tts",),
                [("start", "poolbot_tts")],
            ),
            (
                "restore script converter fails before the overwrite transaction starts",
                runs("pg_restore", DATABASE),
                1,
                APP_CONTAINERS,
                [("compose-up", *APP_CONTAINERS)],
            ),
            (
                "psql reports a restore script error, so the overwrite transaction rolled back",
                resets_target,
                PSQL_SCRIPT_ERROR_EXIT_STATUS,
                APP_CONTAINERS,
                [("compose-up", *APP_CONTAINERS)],
            ),
        )
        for name, failing, failure_status, running_apps, expected_restart in cases:
            with self.subTest(name):
                containers = self.already_migrated_host()
                for app in APP_CONTAINERS:
                    containers[app]["State"]["Running"] = app in running_apps
                docker = RecordingDocker(
                    containers,
                    named_volume_report=DIVERGED_REPORT,
                    failing=failing,
                    failure_status=failure_status,
                )

                _, error, output = self.migrate(docker, allow_target_overwrite=True)

                self.assertIsInstance(error, subprocess.CalledProcessError)
                self.assertEqual(
                    expected_restart,
                    docker.lifecycle(since=docker.index_of(failing) + 1),
                )
                self.assertIn(
                    f"Restarting containers stopped by this run: {', '.join(running_apps)}",
                    output,
                )

    def test_failed_restart_does_not_replace_the_original_failure(self) -> None:
        def failing(command: list[str]) -> bool:
            return runs("pg_dump", SNAPSHOT_SOURCE)(command) or command[1] == "start"

        docker = RecordingDocker(
            self.already_migrated_host(), named_volume_report=DIVERGED_REPORT, failing=failing
        )

        _, error, output = self.migrate(docker, allow_target_overwrite=True)

        assert isinstance(error, subprocess.CalledProcessError)
        self.assertIn("pg_dump", error.cmd)
        self.assertIn("make docker-up", output)

    def test_a_container_that_fails_to_restart_does_not_keep_the_others_stopped(self) -> None:
        first, *others = APP_CONTAINERS

        def failing(command: list[str]) -> bool:
            restarting_first = command[1:] == ["start", first]
            return runs("pg_dump", SNAPSHOT_SOURCE)(command) or restarting_first

        docker = RecordingDocker(
            self.already_migrated_host(), named_volume_report=DIVERGED_REPORT, failing=failing
        )

        _, error, output = self.migrate(docker, allow_target_overwrite=True)

        assert isinstance(error, subprocess.CalledProcessError)
        self.assertIn("pg_dump", error.cmd)
        restarted = [event for event in docker.lifecycle() if event[0] == "start"]
        self.assertEqual([("start", name) for name in APP_CONTAINERS], restarted)
        self.assertIn(f"Could not restart {first}", output)
        for name in others:
            self.assertNotIn(f"Could not restart {name}", output)

    def test_containers_stay_stopped_when_their_previous_database_cannot_be_restored(self) -> None:
        cases = (
            (
                "legacy database container was replaced by the named-volume target",
                self.legacy_host(),
                EMPTY_REPORT,
                LEGACY_REPORT,
                runs("pg_restore", DATABASE),
                subprocess.CalledProcessError,
            ),
            (
                "target was overwritten and failed verification",
                self.already_migrated_host(),
                DIVERGED_REPORT,
                EMPTY_REPORT,
                never,
                ValueError,
            ),
        )
        for name, containers, named_volume_report, restored_report, failing, error_type in cases:
            with self.subTest(name):
                docker = RecordingDocker(
                    containers,
                    named_volume_report=named_volume_report,
                    restored_report=restored_report,
                    failing=failing,
                )

                _, error, output = self.migrate(docker, allow_target_overwrite=True)

                self.assertIsInstance(error, error_type)
                self.assertNotIn(("start", "poolbot"), docker.lifecycle())
                self.assertEqual([("compose-up", DATABASE)], docker.lifecycle()[-1:])
                self.assertIn(f"Leaving {', '.join(APP_CONTAINERS)} stopped because", output)

    def test_containers_stay_stopped_when_cleanup_fails_after_the_restore_committed(self) -> None:
        cases = (
            (
                "overwrite of a live named-volume target",
                self.already_migrated_host(),
                DIVERGED_REPORT,
                resets_target,
            ),
            (
                "first restore into an empty named-volume target",
                self.legacy_host(),
                EMPTY_REPORT,
                runs("pg_restore", DATABASE, "--single-transaction"),
            ),
        )
        for name, containers, named_volume_report, commits_restore in cases:
            with self.subTest(name):
                restore_committed = False

                def cleanup_after_commit(command: list[str]) -> bool:
                    nonlocal restore_committed
                    if commits_restore(command):
                        restore_committed = True
                        return False
                    removes_container_file = command[1] == "exec" and "rm" in command
                    return restore_committed and removes_container_file

                docker = RecordingDocker(
                    containers, named_volume_report=named_volume_report, failing=cleanup_after_commit
                )

                _, error, output = self.migrate(docker, allow_target_overwrite=True)

                self.assertIsInstance(error, subprocess.CalledProcessError)
                self.assertEqual([], docker.lifecycle(since=docker.index_of(commits_restore) + 1))
                self.assertIn(f"Leaving {', '.join(APP_CONTAINERS)} stopped because", output)

    def test_interrupted_migration_restarts_the_containers_this_run_stopped(self) -> None:
        cases = (
            (
                "interrupted while dumping the source, before any container is removed",
                runs("pg_dump", SNAPSHOT_SOURCE),
                [("start", name) for name in APP_CONTAINERS],
            ),
            (
                "interrupted while dumping the target, after containers were removed",
                runs("pg_dump", DATABASE),
                [("compose-up", *APP_CONTAINERS)],
            ),
        )
        for name, interrupted_at, expected_restart in cases:
            with self.subTest(name):
                docker = RecordingDocker(
                    self.already_migrated_host(),
                    named_volume_report=DIVERGED_REPORT,
                    interrupted_at=interrupted_at,
                )

                _, error, _ = self.migrate(docker, allow_target_overwrite=True)

                self.assertIsInstance(error, KeyboardInterrupt)
                self.assertEqual(
                    expected_restart,
                    docker.lifecycle(since=docker.index_of(interrupted_at) + 1),
                )

    def test_apps_stay_stopped_once_the_restore_transaction_started_without_a_proven_rollback(self) -> None:
        overwrite = (self.already_migrated_host, DIVERGED_REPORT, resets_target)
        first_restore = (
            self.already_migrated_host,
            EMPTY_REPORT,
            runs("pg_restore", DATABASE, "--single-transaction"),
        )
        cases = (
            ("overwrite commits, then an interrupt arrives", overwrite, {"interrupted_after": True}),
            ("interrupt while the overwrite client is in flight", overwrite, {"interrupted_at": True}),
            ("overwrite client exits 1", overwrite, {"failing": True, "failure_status": 1}),
            ("overwrite client exits 2", overwrite, {"failing": True, "failure_status": 2}),
            ("first restore commits, then an interrupt arrives", first_restore, {"interrupted_after": True}),
            ("first restore client exits 1", first_restore, {"failing": True, "failure_status": 1}),
        )
        for name, (containers, named_volume_report, transaction), outcome in cases:
            with self.subTest(name):
                docker = RecordingDocker(
                    containers(),
                    named_volume_report=named_volume_report,
                    **{
                        option: transaction if value is True else value
                        for option, value in outcome.items()
                    },
                )

                _, error, output = self.migrate(docker, allow_target_overwrite=True)

                self.assertIsNotNone(error)
                self.assertEqual([], docker.lifecycle(since=docker.index_of(transaction) + 1))
                self.assertIn(
                    f"Leaving {', '.join(APP_CONTAINERS)} stopped because {TARGET_POSSIBLY_REPLACED}",
                    output,
                )

    def test_running_database_is_brought_back_when_no_app_container_was_running(self) -> None:
        containers = self.already_migrated_host()
        for app in APP_CONTAINERS:
            containers[app]["State"]["Running"] = False
        database_start_fails_once = only_first(runs("compose", "up", DATABASE))
        docker = RecordingDocker(
            containers, named_volume_report=DIVERGED_REPORT, failing=database_start_fails_once
        )

        _, error, output = self.migrate(docker, allow_target_overwrite=True)

        self.assertIsInstance(error, subprocess.CalledProcessError)
        self.assertEqual(
            [("compose-up", DATABASE)],
            docker.lifecycle(since=docker.index_of(runs("compose", "up", DATABASE)) + 1),
        )
        self.assertTrue(docker.containers[DATABASE]["State"]["Running"])
        self.assertIn(f"Restarting containers stopped by this run: {DATABASE}", output)

    def test_removed_running_database_is_brought_back_together_with_the_apps_that_were_running(self) -> None:
        database_start_fails_once = only_first(runs("compose", "up", DATABASE))
        docker = RecordingDocker(
            self.already_migrated_host(),
            named_volume_report=DIVERGED_REPORT,
            failing=database_start_fails_once,
        )

        _, error, _ = self.migrate(docker, allow_target_overwrite=True)

        self.assertIsInstance(error, subprocess.CalledProcessError)
        self.assertEqual(
            [("compose-up", DATABASE, *APP_CONTAINERS)],
            docker.lifecycle(since=docker.index_of(runs("compose", "up", DATABASE)) + 1),
        )

    def test_possibly_replaced_target_is_reported_when_no_app_container_was_running(self) -> None:
        containers = self.already_migrated_host()
        for app in APP_CONTAINERS:
            containers[app]["State"]["Running"] = False
        docker = RecordingDocker(
            containers, named_volume_report=DIVERGED_REPORT, interrupted_after=resets_target
        )

        _, error, output = self.migrate(docker, allow_target_overwrite=True)

        self.assertIsInstance(error, KeyboardInterrupt)
        self.assertEqual([], docker.lifecycle(since=docker.index_of(resets_target) + 1))
        self.assertIn(f"Leaving the app stack stopped because {TARGET_POSSIBLY_REPLACED}", output)

    def test_container_whose_stop_was_interrupted_is_restarted(self) -> None:
        stops_first_app = runs("stop", APP_CONTAINERS[0])
        docker = RecordingDocker(
            self.already_migrated_host(),
            named_volume_report=DIVERGED_REPORT,
            interrupted_after=stops_first_app,
        )

        _, error, _ = self.migrate(docker, allow_target_overwrite=True)

        self.assertIsInstance(error, KeyboardInterrupt)
        self.assertEqual(
            [("start", APP_CONTAINERS[0])],
            docker.lifecycle(since=docker.index_of(stops_first_app) + 1),
        )

    def test_sigterm_recovers_stopped_containers_and_exits_with_the_signal_status(self) -> None:
        dumps_source = runs("pg_dump", SNAPSHOT_SOURCE)
        starts_first_app = runs("start", APP_CONTAINERS[0])
        cases = (
            ("sigterm after the app containers were stopped", dumps_source),
            (
                "second sigterm while recovery is restarting containers",
                lambda command: dumps_source(command) or starts_first_app(command),
            ),
        )
        for name, sigterm_at in cases:
            with self.subTest(name):
                handler_before = signal.signal(signal.SIGTERM, fail_on_unhandled_sigterm)
                self.addCleanup(signal.signal, signal.SIGTERM, handler_before)
                docker = RecordingDocker(
                    self.already_migrated_host(),
                    named_volume_report=DIVERGED_REPORT,
                    sigterm_at=sigterm_at,
                )

                exit_status, output = self.run_main(docker, allow_target_overwrite=True)

                self.assertEqual(SIGTERM_EXIT_STATUS, exit_status)
                self.assertEqual(
                    [("start", app) for app in APP_CONTAINERS],
                    docker.lifecycle(since=docker.index_of(dumps_source) + 1),
                )
                self.assertTrue(
                    all(docker.containers[app]["State"]["Running"] for app in APP_CONTAINERS)
                )
                self.assertIn("SIGTERM", output)
                self.assertIs(fail_on_unhandled_sigterm, signal.getsignal(signal.SIGTERM))

    def test_overwrite_dumps_the_target_before_resetting_and_restoring_in_one_transaction(self) -> None:
        docker = RecordingDocker(self.already_migrated_host(), named_volume_report=DIVERGED_REPORT)

        result, error, _ = self.migrate(docker, allow_target_overwrite=True)

        self.assertIsNone(error)
        assert result is not None
        self.assertEqual("reset-and-restore", result.action)

        target_dump = result.workspace / TARGET_DUMP_NAME
        self.assertEqual(str(target_dump), docker.dump_targets.get(DATABASE))
        self.assertEqual(f"dump of {DATABASE}".encode(), target_dump.read_bytes())
        self.assertTrue((result.workspace / f"{TARGET_DUMP_NAME}.sha256").exists())

        reset_commands = [command for command in docker.commands if resets_target(command)]
        self.assertEqual(1, len(reset_commands))
        reset_and_restore = reset_commands[0]
        self.assertLess(
            docker.index_of(runs("pg_dump", DATABASE)),
            docker.index_of(resets_target),
        )
        self.assertIn("psql", reset_and_restore)
        self.assertIn("--single-transaction", reset_and_restore)
        self.assertEqual("ON_ERROR_STOP=1", reset_and_restore[reset_and_restore.index("-v") + 1])
        restore_script = reset_and_restore[reset_and_restore.index("-f") + 1]
        self.assertLess(
            next(index for index, argument in enumerate(reset_and_restore) if "DROP SCHEMA" in argument),
            reset_and_restore.index("-f"),
        )

        script_writers = [
            command
            for command in docker.commands
            if "pg_restore" in command and restore_script in command
        ]
        self.assertEqual(1, len(script_writers))
        self.assertNotIn("-d", script_writers[0])
        self.assertNotIn("--single-transaction", script_writers[0])
        self.assertLess(docker.commands.index(script_writers[0]), docker.index_of(resets_target))
        self.assertFalse(
            [command for command in docker.commands if "pg_restore" in command and "-d" in command]
        )


if __name__ == "__main__":
    _ = unittest.main()
