#!/usr/bin/env python3

from __future__ import annotations

import argparse
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from types import FrameType
from typing import Any, Callable, Iterator, TypeVar, cast
import uuid


REPO_ROOT = Path(__file__).resolve().parents[1]
DOCKER = ["docker"]
CONTAINER_NAME = "poolbot_postgresql"
APP_CONTAINER_NAMES = ("poolbot", "poolbot_tts")
TEMP_SOURCE_CONTAINER_NAME = "poolbot_legacy_migration_source"
DEFAULT_BACKUP_DIR = Path.home() / "poolbot-backups"
DEFAULT_LEGACY_DATA_DIR = REPO_ROOT / "data" / "postgres"
RUNTIME_COMPATIBILITY_OWNER = "internal/database/database.go"
T = TypeVar("T")
TargetReplacement = Callable[[frozenset[int]], AbstractContextManager[None]]
SOURCE_TABLES_SQL = """
SELECT COALESCE(
  json_agg(format('%I.%I', schemaname, tablename) ORDER BY format('%I.%I', schemaname, tablename)),
  '[]'::json
)
FROM pg_tables
WHERE schemaname = 'public';
"""
SOURCE_ROW_COUNTS_SQL = """
WITH table_counts AS (
  SELECT
    format('%I.%I', schemaname, tablename) AS table_name,
    (xpath(
      '/row/count/text()',
      query_to_xml(
        format('SELECT count(*) AS count FROM %I.%I', schemaname, tablename),
        false,
        true,
        ''
      )
    ))[1]::text::bigint AS row_count
  FROM pg_tables
  WHERE schemaname = 'public'
)
SELECT COALESCE(json_object_agg(table_name, row_count ORDER BY table_name), '{}'::json)
FROM table_counts;
"""
SOURCE_SEQUENCES_SQL = """
WITH sequence_state AS (
  SELECT
    format('%I.%I', schemaname, sequencename) AS sequence_name,
    (xpath(
      '/row/last_value/text()',
      query_to_xml(
        format('SELECT last_value FROM %I.%I', schemaname, sequencename),
        false,
        true,
        ''
      )
    ))[1]::text::bigint AS last_value,
    (xpath(
      '/row/is_called/text()',
      query_to_xml(
        format('SELECT is_called FROM %I.%I', schemaname, sequencename),
        false,
        true,
        ''
      )
    ))[1]::text::boolean AS is_called
  FROM pg_sequences
  WHERE schemaname = 'public'
)
SELECT COALESCE(
  json_object_agg(
    sequence_name,
    json_build_object('last_value', last_value, 'is_called', is_called)
    ORDER BY sequence_name
  ),
  '{}'::json
)
FROM sequence_state;
"""
SOURCE_SCHEMA_FINGERPRINT_SQL = """
WITH schema_migrations_state AS (
  SELECT CASE
    WHEN to_regclass('public.schema_migrations') IS NULL THEN false
    ELSE NOT COALESCE(
      (
        xpath(
          '/row/present/text()',
          query_to_xml(
            'SELECT EXISTS (SELECT 1 FROM public.schema_migrations LIMIT 1) AS present',
            false,
            true,
            ''
          )
        )
      )[1]::text::boolean,
      false
    )
  END AS ignore_empty_schema_migrations
),
schema_lines AS (
  SELECT format(
    'schema|%I',
    ns.nspname
  ) AS line
  FROM pg_namespace AS ns
  WHERE ns.nspname = 'public'

  UNION ALL

  SELECT format(
    'relation|%I.%I|%s|rowsecurity=%s|forcerowsecurity=%s|options=%s',
    ns.nspname,
    cls.relname,
    cls.relkind,
    cls.relrowsecurity,
    cls.relforcerowsecurity,
    COALESCE(array_to_string(cls.reloptions, ','), '')
  )
  FROM pg_class AS cls
  JOIN pg_namespace AS ns ON ns.oid = cls.relnamespace
  CROSS JOIN schema_migrations_state
  WHERE ns.nspname = 'public'
    AND cls.relkind IN ('r', 'p')
    AND NOT (
      schema_migrations_state.ignore_empty_schema_migrations
      AND cls.relname = 'schema_migrations'
    )

  UNION ALL

  SELECT format(
    'column|%I.%I|%s|%I|%s|%s|%s|%s|%s',
    ns.nspname,
    cls.relname,
    attr.attnum,
    attr.attname,
    format_type(attr.atttypid, attr.atttypmod),
    attr.attnotnull,
    COALESCE(pg_get_expr(def.adbin, def.adrelid), ''),
    attr.attidentity,
    attr.attgenerated
  )
  FROM pg_class AS cls
  JOIN pg_namespace AS ns ON ns.oid = cls.relnamespace
  JOIN pg_attribute AS attr ON attr.attrelid = cls.oid
  LEFT JOIN pg_attrdef AS def ON def.adrelid = cls.oid AND def.adnum = attr.attnum
  CROSS JOIN schema_migrations_state
  WHERE ns.nspname = 'public'
    AND cls.relkind IN ('r', 'p')
    AND attr.attnum > 0
    AND NOT attr.attisdropped
    AND NOT (
      schema_migrations_state.ignore_empty_schema_migrations
      AND cls.relname = 'schema_migrations'
    )

  UNION ALL

  SELECT format(
    'view|%I.%I|%s|populated=%s|options=%s',
    ns.nspname,
    cls.relname,
    pg_get_viewdef(cls.oid, true),
    cls.relispopulated,
    COALESCE(array_to_string(cls.reloptions, ','), '')
  )
  FROM pg_class AS cls
  JOIN pg_namespace AS ns ON ns.oid = cls.relnamespace
  WHERE ns.nspname = 'public'
    AND cls.relkind IN ('v', 'm')

  UNION ALL

  SELECT format(
    'sequence|%I.%I|type=%s|start=%s|min=%s|max=%s|increment=%s|cycle=%s|cache=%s|owned_by=%s',
    ns.nspname,
    cls.relname,
    format_type(seq.seqtypid, NULL),
    seq.seqstart,
    seq.seqmin,
    seq.seqmax,
    seq.seqincrement,
    seq.seqcycle,
    seq.seqcache,
    CASE
      WHEN depattr.attname IS NULL THEN ''
      ELSE format('%I.%I.%I', depns.nspname, depcls.relname, depattr.attname)
    END
  )
  FROM pg_class AS cls
  JOIN pg_namespace AS ns ON ns.oid = cls.relnamespace
  JOIN pg_sequence AS seq ON seq.seqrelid = cls.oid
  LEFT JOIN pg_depend AS dep
    ON dep.classid = 'pg_class'::regclass
    AND dep.objid = cls.oid
    AND dep.objsubid = 0
    AND dep.refclassid = 'pg_class'::regclass
    AND dep.deptype IN ('a', 'i')
  LEFT JOIN pg_class AS depcls ON depcls.oid = dep.refobjid
  LEFT JOIN pg_namespace AS depns ON depns.oid = depcls.relnamespace
  LEFT JOIN pg_attribute AS depattr
    ON depattr.attrelid = dep.refobjid
    AND depattr.attnum = dep.refobjsubid
  WHERE ns.nspname = 'public'
    AND cls.relkind = 'S'

  UNION ALL

  SELECT format(
    'constraint|%I.%I|%I|%s',
    ns.nspname,
    cls.relname,
    con.conname,
    pg_get_constraintdef(con.oid, true)
  )
  FROM pg_constraint AS con
  JOIN pg_class AS cls ON cls.oid = con.conrelid
  JOIN pg_namespace AS ns ON ns.oid = cls.relnamespace
  CROSS JOIN schema_migrations_state
  WHERE ns.nspname = 'public'
    AND NOT (
      schema_migrations_state.ignore_empty_schema_migrations
      AND cls.relname = 'schema_migrations'
    )

  UNION ALL

  SELECT format(
    'type|%I.%I|%s|category=%s|base=%s|notnull=%s|default=%s|collation=%s',
    ns.nspname,
    typ.typname,
    typ.typtype,
    typ.typcategory,
    CASE
      WHEN typ.typbasetype = 0 THEN ''
      ELSE format_type(typ.typbasetype, typ.typtypmod)
    END,
    typ.typnotnull,
    COALESCE(typ.typdefault, ''),
    COALESCE(coll.collname, '')
  )
  FROM pg_type AS typ
  JOIN pg_namespace AS ns ON ns.oid = typ.typnamespace
  LEFT JOIN pg_class AS typcls ON typcls.oid = typ.typrelid
  LEFT JOIN pg_collation AS coll ON coll.oid = typ.typcollation
  WHERE ns.nspname = 'public'
    AND typ.typtype IN ('c', 'd', 'e', 'r', 'm')
    AND typ.typisdefined
    AND (typ.typrelid = 0 OR typcls.relkind = 'c')

  UNION ALL

  SELECT format(
    'type_attribute|%I.%I|%s|%I|%s|%s|%s',
    ns.nspname,
    typ.typname,
    attr.attnum,
    attr.attname,
    format_type(attr.atttypid, attr.atttypmod),
    attr.attnotnull,
    COALESCE(pg_get_expr(def.adbin, def.adrelid), '')
  )
  FROM pg_type AS typ
  JOIN pg_namespace AS ns ON ns.oid = typ.typnamespace
  JOIN pg_class AS cls ON cls.oid = typ.typrelid AND cls.relkind = 'c'
  JOIN pg_attribute AS attr ON attr.attrelid = cls.oid
  LEFT JOIN pg_attrdef AS def ON def.adrelid = cls.oid AND def.adnum = attr.attnum
  WHERE ns.nspname = 'public'
    AND typ.typtype = 'c'
    AND attr.attnum > 0
    AND NOT attr.attisdropped

  UNION ALL

  SELECT format(
    'enum_label|%I.%I|%s|%s',
    ns.nspname,
    typ.typname,
    enum.enumsortorder,
    enum.enumlabel
  )
  FROM pg_enum AS enum
  JOIN pg_type AS typ ON typ.oid = enum.enumtypid
  JOIN pg_namespace AS ns ON ns.oid = typ.typnamespace
  WHERE ns.nspname = 'public'

  UNION ALL

  SELECT format(
    'domain_constraint|%I.%I|%I|%s',
    ns.nspname,
    typ.typname,
    con.conname,
    pg_get_constraintdef(con.oid, true)
  )
  FROM pg_constraint AS con
  JOIN pg_type AS typ ON typ.oid = con.contypid
  JOIN pg_namespace AS ns ON ns.oid = typ.typnamespace
  WHERE ns.nspname = 'public'

  UNION ALL

  SELECT format(
    'range|%I.%I|subtype=%s|collation=%s|opclass=%s|canonical=%s|subdiff=%s|multitype=%s',
    ns.nspname,
    typ.typname,
    format_type(rng.rngsubtype, NULL),
    COALESCE(coll.collname, ''),
    rng.rngsubopc::regclass,
    rng.rngcanonical::regproc,
    rng.rngsubdiff::regproc,
    CASE
      WHEN rng.rngmultitypid = 0 THEN ''
      ELSE format_type(rng.rngmultitypid, NULL)
    END
  )
  FROM pg_range AS rng
  JOIN pg_type AS typ ON typ.oid = rng.rngtypid
  JOIN pg_namespace AS ns ON ns.oid = typ.typnamespace
  LEFT JOIN pg_collation AS coll ON coll.oid = rng.rngcollation
  WHERE ns.nspname = 'public'

  UNION ALL

  SELECT format(
    'policy|%I.%I|%I|permissive=%s|cmd=%s|roles=%s|qual=%s|with_check=%s',
    ns.nspname,
    cls.relname,
    pol.polname,
    pol.polpermissive,
    pol.polcmd,
    COALESCE(
      (
        SELECT string_agg(
          COALESCE(quote_ident(pol_role.rolname), 'PUBLIC'),
          ',' ORDER BY COALESCE(pol_role.rolname, 'PUBLIC')
        )
        FROM unnest(pol.polroles) AS role_oid
        LEFT JOIN pg_roles AS pol_role ON pol_role.oid = role_oid
      ),
      ''
    ),
    COALESCE(pg_get_expr(pol.polqual, pol.polrelid), ''),
    COALESCE(pg_get_expr(pol.polwithcheck, pol.polrelid), '')
  )
  FROM pg_policy AS pol
  JOIN pg_class AS cls ON cls.oid = pol.polrelid
  JOIN pg_namespace AS ns ON ns.oid = cls.relnamespace
  CROSS JOIN schema_migrations_state
  WHERE ns.nspname = 'public'
    AND NOT (
      schema_migrations_state.ignore_empty_schema_migrations
      AND cls.relname = 'schema_migrations'
    )

  UNION ALL

  SELECT format(
    'index|%I.%I|%I|%s',
    ns.nspname,
    tbl.relname,
    idx.relname,
    pg_get_indexdef(idx.oid)
  )
  FROM pg_index AS ind
  JOIN pg_class AS tbl ON tbl.oid = ind.indrelid
  JOIN pg_namespace AS ns ON ns.oid = tbl.relnamespace
  JOIN pg_class AS idx ON idx.oid = ind.indexrelid
  CROSS JOIN schema_migrations_state
  WHERE ns.nspname = 'public'
    AND NOT (
      schema_migrations_state.ignore_empty_schema_migrations
      AND tbl.relname = 'schema_migrations'
    )
  UNION ALL

  SELECT format(
    'trigger|%I.%I|%I|%s|%s',
    ns.nspname,
    cls.relname,
    trig.tgname,
    trig.tgenabled,
    pg_get_triggerdef(trig.oid, true)
  )
  FROM pg_trigger AS trig
  JOIN pg_class AS cls ON cls.oid = trig.tgrelid
  JOIN pg_namespace AS ns ON ns.oid = cls.relnamespace
  CROSS JOIN schema_migrations_state
  WHERE ns.nspname = 'public'
    AND NOT trig.tgisinternal
    AND NOT (
      schema_migrations_state.ignore_empty_schema_migrations
      AND cls.relname = 'schema_migrations'
    )

  UNION ALL

  SELECT format(
    'function|%I|%I|%s|%s',
    ns.nspname,
    proc.proname,
    pg_get_function_identity_arguments(proc.oid),
    pg_get_functiondef(proc.oid)
  )
  FROM pg_proc AS proc
  JOIN pg_namespace AS ns ON ns.oid = proc.pronamespace
  WHERE ns.nspname = 'public'
    AND proc.prokind IN ('f', 'p')

  UNION ALL

  SELECT format(
    'extension|%I|version=%s|config=%s',
    ext.extname,
    ext.extversion,
    COALESCE(
      (
        SELECT string_agg(
          format('%I.%I:%s', cfg_ns.nspname, cfg_cls.relname, COALESCE(cfg.condition, '')),
          ',' ORDER BY cfg_ns.nspname, cfg_cls.relname
        )
        FROM unnest(ext.extconfig, ext.extcondition) AS cfg(class_oid, condition)
        JOIN pg_class AS cfg_cls ON cfg_cls.oid = cfg.class_oid
        JOIN pg_namespace AS cfg_ns ON cfg_ns.oid = cfg_cls.relnamespace
      ),
      ''
    )
  )
  FROM pg_extension AS ext
  JOIN pg_namespace AS ns ON ns.oid = ext.extnamespace
  WHERE ns.nspname = 'public'
)
SELECT COALESCE(md5(string_agg(line, '\n' ORDER BY line)), md5(''))
FROM schema_lines;
"""
SCHEMA_MIGRATIONS_TABLE = "public.schema_migrations"
POSTGRES_DATA_DIR = "/var/lib/postgresql/data"
TARGET_BEFORE_OVERWRITE_DUMP_NAME = "poolbot-target-before-overwrite.dump"
RESET_TARGET_SQL = "DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;"
PSQL_SCRIPT_ERROR_EXIT_STATUS = 3
TARGET_POSSIBLY_REPLACED_REASON = (
    "the named-volume target database may have been replaced during this run; "
    "verify it before starting the stack"
)
TARGET_REPLACED_REASON = "the named-volume target database was replaced during this run"
SIGTERM_EXIT_STATUS = 128 + signal.SIGTERM
RECOVERY_SHIELDED_SIGNALS = (signal.SIGINT, signal.SIGTERM)


@dataclass(frozen=True)
class DatabaseConfig:
    user: str
    password: str
    name: str


@dataclass(frozen=True)
class RuntimeSettings:
    backup_root: Path
    legacy_data_dir: Path
    start_after_migrate: bool
    allow_target_overwrite: bool
    project_dir: Path
    db: DatabaseConfig
    source_db: DatabaseConfig


@dataclass(frozen=True)
class SourceContainer:
    id: str
    name: str
    mount_source: Path
    mount_destination: str


@dataclass
class StoppedAppStack:
    containers: list[str]
    containers_removed: bool = False
    running_database_removed: bool = False
    left_stopped_reason: str = ""


@dataclass(frozen=True)
class MigrationResult:
    workspace: Path
    action: str
    started_app_stack: bool
    source_mode: str


class MigrationTerminated(BaseException):
    pass


def log(message: str) -> None:
    print(f"-> {message}")


def fatal(message: str) -> int:
    print(f"Error: {message}", file=sys.stderr)
    return 1


def called_process_error_message(exc: subprocess.CalledProcessError) -> str:
    parts = [str(exc)]
    for label, value in (("stderr", exc.stderr), ("stdout", exc.stdout)):
        if value is None:
            continue
        if isinstance(value, bytes):
            rendered = value.decode("utf-8", errors="replace")
        else:
            rendered = str(value)
        rendered = rendered.strip()
        if rendered:
            parts.append(f"{label}:\n{rendered}")
    return "\n".join(parts)


def env_flag(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def load_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Safely migrate a legacy ./data/postgres bind-mount database into the current named-volume Postgres service."
    )
    _ = parser.add_argument(
        "--backup-dir",
        default=os.environ.get("BACKUP_DIR", str(DEFAULT_BACKUP_DIR)),
        help="directory outside the repo where migration artifacts are stored",
    )
    _ = parser.add_argument(
        "--legacy-data-dir",
        default=os.environ.get("LEGACY_DATA_DIR", str(DEFAULT_LEGACY_DATA_DIR)),
        help="legacy PostgreSQL bind-mount directory to validate against",
    )
    _ = parser.add_argument(
        "--project-dir",
        default=str(REPO_ROOT),
        help="repository root containing docker-compose.yml",
    )
    _ = parser.add_argument(
        "--start-after-migrate",
        action="store_true",
        default=env_flag("START_AFTER_MIGRATE", False),
        help="also start poolbot_tts and poolbot after DB restore verification",
    )
    _ = parser.add_argument(
        "--allow-target-overwrite",
        action="store_true",
        default=env_flag("ALLOW_TARGET_OVERWRITE", False),
        help="allow resetting a non-empty named-volume target before restore",
    )
    return parser.parse_args()


def resolve_runtime_settings(args: argparse.Namespace) -> RuntimeSettings:
    project_dir = Path(args.project_dir).expanduser().resolve()
    env_file = load_dotenv(project_dir / ".env")
    db = DatabaseConfig(
        user=os.environ.get("DATABASE_USER") or env_file.get("DATABASE_USER") or "poolbot",
        password=os.environ.get("DATABASE_PASSWORD")
        or env_file.get("DATABASE_PASSWORD")
        or "poolbot_password",
        name=os.environ.get("DATABASE_NAME") or env_file.get("DATABASE_NAME") or "poolbot",
    )
    source_db = DatabaseConfig(
        user=os.environ.get("SOURCE_DATABASE_USER") or db.user,
        password=os.environ.get("SOURCE_DATABASE_PASSWORD") or db.password,
        name=os.environ.get("SOURCE_DATABASE_NAME") or db.name,
    )
    return RuntimeSettings(
        backup_root=Path(args.backup_dir).expanduser().resolve(),
        legacy_data_dir=Path(args.legacy_data_dir).expanduser().resolve(),
        start_after_migrate=bool(args.start_after_migrate),
        allow_target_overwrite=bool(args.allow_target_overwrite),
        project_dir=project_dir,
        db=db,
        source_db=source_db,
    )


def ensure_safe_paths(settings: RuntimeSettings) -> None:
    compose_path = settings.project_dir / "docker-compose.yml"
    if not compose_path.exists():
        raise ValueError(f"missing docker-compose.yml under {settings.project_dir}")
    if settings.backup_root == settings.project_dir or settings.project_dir in settings.backup_root.parents:
        raise ValueError("BACKUP_DIR must be outside the repository root")
    if settings.backup_root == settings.legacy_data_dir or settings.legacy_data_dir in settings.backup_root.parents:
        raise ValueError("BACKUP_DIR must not live inside the legacy PostgreSQL data directory")


def ensure_legacy_data_dir(legacy_data_dir: Path) -> None:
    if not legacy_data_dir.exists():
        raise ValueError(f"legacy data directory does not exist: {legacy_data_dir}")
    if not legacy_data_dir.is_dir():
        raise ValueError(f"legacy data directory is not a directory: {legacy_data_dir}")
    try:
        has_pg_version = (legacy_data_dir / "PG_VERSION").exists()
    except OSError:
        # Docker-created PostgreSQL data directories are often not host-readable.
        # Defer validation to read_legacy_pg_version(), which has a Docker root-assisted
        # path that can distinguish an unreadable file from a missing/invalid one.
        return
    if not has_pg_version:
        raise ValueError(
            f"legacy data directory does not look like a PostgreSQL data directory: {legacy_data_dir}"
        )


def read_legacy_pg_version(legacy_data_dir: Path) -> str:
    pg_version_path = legacy_data_dir / "PG_VERSION"
    try:
        return pg_version_path.read_text(encoding="utf-8").strip()
    except OSError:
        log("PG_VERSION is not host-readable; reading it with Docker root assistance")
        try:
            result = run_command(
                [
                    *DOCKER,
                    "run",
                    "--rm",
                    "-u",
                    "0:0",
                    "-v",
                    f"{legacy_data_dir}:/legacy:ro",
                    "postgres:16-alpine",
                    "sh",
                    "-c",
                    "cat /legacy/PG_VERSION",
                ],
                capture_output=True,
            )
        except subprocess.CalledProcessError as docker_exc:
            raise ValueError(
                "failed to read PG_VERSION from the legacy PostgreSQL data directory; "
                "check Docker permissions/rootless bind-mount access or start the legacy "
                "container and rerun the migration from the running-container path"
            ) from docker_exc
        version = result.stdout.strip()
        if not version:
            raise ValueError(
                f"legacy data directory has an empty PG_VERSION file: {legacy_data_dir}"
            )
        return version


def run_command(
    command: list[str],
    *,
    cwd: Path | None = None,
    capture_output: bool = False,
    input_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command,
        cwd=cwd,
        check=True,
        capture_output=capture_output,
        input=input_text,
        text=True,
    )


def run_command_bytes(
    command: list[str],
    *,
    cwd: Path | None = None,
    stdin_path: Path | None = None,
    stdout_path: Path | None = None,
) -> subprocess.CompletedProcess[bytes]:
    stdin_handle = stdin_path.open("rb") if stdin_path is not None else None
    stdout_handle = stdout_path.open("wb") if stdout_path is not None else None
    try:
        return subprocess.run(
            command,
            cwd=cwd,
            check=True,
            stdin=stdin_handle,
            stdout=stdout_handle,
        )
    finally:
        if stdin_handle is not None:
            stdin_handle.close()
        if stdout_handle is not None:
            stdout_handle.close()


def command_exists(command: str) -> bool:
    return subprocess.run(
        [command, "--version"],
        check=False,
        capture_output=True,
        text=True,
    ).returncode == 0


def docker_compose_available() -> bool:
    return subprocess.run(
        [*DOCKER, "compose", "version"],
        check=False,
        capture_output=True,
        text=True,
    ).returncode == 0


def ensure_host_dependencies() -> None:
    missing: list[str] = []
    for command in ("docker",):
        if not command_exists(command):
            missing.append(command)
    if missing:
        raise ValueError(f"missing required host dependency: {', '.join(missing)}")
    if not docker_compose_available():
        raise ValueError("missing required host dependency: docker compose")
    return


def inspect_container(name: str) -> dict[str, Any] | None:
    result = subprocess.run(
        [*DOCKER, "inspect", name],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        return None
    payload = cast(list[dict[str, Any]], json.loads(result.stdout))
    return payload[0] if payload else None


def source_container_from_inspect(
    inspect_payload: dict[str, Any] | None, legacy_data_dir: Path
) -> SourceContainer | None:
    if inspect_payload is None:
        return None
    state = cast(dict[str, Any], inspect_payload.get("State") or {})
    if not state.get("Running"):
        return None
    legacy_mount = legacy_bind_mount_from_inspect(inspect_payload, legacy_data_dir)
    if legacy_mount is None:
        return None
    name = str(inspect_payload.get("Name", "")).lstrip("/") or CONTAINER_NAME
    container_id = str(inspect_payload.get("Id", ""))
    return SourceContainer(
        id=container_id,
        name=name,
        mount_source=Path(str(legacy_mount.get("Source", ""))).resolve(),
        mount_destination=str(legacy_mount.get("Destination", "")),
    )


def legacy_bind_mount_from_inspect(
    inspect_payload: dict[str, Any] | None, legacy_data_dir: Path
) -> dict[str, Any] | None:
    if inspect_payload is None:
        return None
    mounts = cast(list[dict[str, Any]], inspect_payload.get("Mounts") or [])
    for mount in mounts:
        if mount.get("Type") != "bind":
            continue
        source = Path(str(mount.get("Source", ""))).resolve()
        destination = str(mount.get("Destination", ""))
        if source == legacy_data_dir.resolve() and destination == POSTGRES_DATA_DIR:
            return mount
    return None


def named_volume_target_is_running(inspect_payload: dict[str, Any] | None) -> bool:
    if inspect_payload is None:
        return False
    state = cast(dict[str, Any], inspect_payload.get("State") or {})
    if not state.get("Running"):
        return False
    mounts = cast(list[dict[str, Any]], inspect_payload.get("Mounts") or [])
    return any(
        mount.get("Type") == "volume" and str(mount.get("Destination", "")) == POSTGRES_DATA_DIR
        for mount in mounts
    )


def env_map_from_container_inspect(inspect_payload: dict[str, Any] | None) -> dict[str, str]:
    if inspect_payload is None:
        return {}
    config = cast(dict[str, Any], inspect_payload.get("Config") or {})
    env_entries = cast(list[str], config.get("Env") or [])
    env_map: dict[str, str] = {}
    for entry in env_entries:
        if "=" not in entry:
            continue
        key, value = entry.split("=", 1)
        env_map[key] = value
    return env_map


def resolve_source_db_config(
    inspect_payload: dict[str, Any] | None, default_source_db: DatabaseConfig
) -> DatabaseConfig:
    env_map = env_map_from_container_inspect(inspect_payload)
    source_user = env_map.get("POSTGRES_USER")
    return DatabaseConfig(
        user=source_user or default_source_db.user,
        password=env_map.get("POSTGRES_PASSWORD") or default_source_db.password,
        name=env_map.get("POSTGRES_DB") or source_user or default_source_db.name,
    )


def stop_container_if_running(name: str, record_stopping: Callable[[str], None]) -> None:
    payload = inspect_container(name)
    if payload is None:
        return
    state = cast(dict[str, Any], payload.get("State") or {})
    if not state.get("Running"):
        return
    record_stopping(name)
    log(f"Stopping running container {name}")
    _ = run_command([*DOCKER, "stop", name], capture_output=True)


def remove_container_if_present(name: str) -> None:
    payload = inspect_container(name)
    if payload is None:
        return
    log(f"Removing container {name}")
    _ = run_command([*DOCKER, "rm", "-f", name], capture_output=True)


def docker_exec_command(
    container: str,
    command: list[str],
    *,
    env: dict[str, str] | None = None,
    stdin: bool = False,
) -> list[str]:
    exec_options: list[str] = []
    if stdin:
        exec_options.append("-i")
    for key, value in (env or {}).items():
        exec_options.extend(["-e", f"{key}={value}"])
    return [*DOCKER, "exec", *exec_options, "-u", "postgres", container, *command]


def postgres_client_command(
    container: str,
    db: DatabaseConfig,
    executable: str,
    extra_args: list[str],
    *,
    pgpass_path: str,
    stdin: bool = False,
) -> list[str]:
    return docker_exec_command(
        container,
        [executable, "-U", db.user, "-d", db.name, *extra_args],
        env={"PGPASSFILE": pgpass_path},
        stdin=stdin,
    )


def pgpass_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace(":", "\\:")


def pgpass_content(db: DatabaseConfig) -> str:
    return (
        f"*:*:{pgpass_escape(db.name)}:{pgpass_escape(db.user)}:"
        f"{pgpass_escape(db.password)}\n"
    )


def temporary_pgpass_path() -> str:
    return f"/tmp/poolbot-migration-pgpass-{uuid.uuid4().hex}"


def temporary_restore_script_path() -> str:
    return f"/tmp/poolbot-migration-restore-{uuid.uuid4().hex}.sql"


def install_container_pgpass(container: str, db: DatabaseConfig, pgpass_path: str) -> None:
    command = docker_exec_command(
        container,
        [
            "sh",
            "-c",
            'umask 077; cat > "$1"; chmod 600 "$1"',
            "sh",
            pgpass_path,
        ],
        stdin=True,
    )
    _ = run_command(command, capture_output=True, input_text=pgpass_content(db))


def remove_container_file(container: str, path: str) -> None:
    command = docker_exec_command(container, ["rm", "-f", path])
    _ = run_command(command, capture_output=True)


def with_container_pgpass(container: str, db: DatabaseConfig, operation: Callable[[str], T]) -> T:
    pgpass_path = temporary_pgpass_path()
    install_container_pgpass(container, db, pgpass_path)
    try:
        return operation(pgpass_path)
    finally:
        remove_container_file(container, pgpass_path)


def run_postgres_client_text(
    container: str,
    db: DatabaseConfig,
    executable: str,
    extra_args: list[str],
    *,
    transaction: AbstractContextManager[None] | None = None,
) -> subprocess.CompletedProcess[str]:
    def operation(pgpass_path: str) -> subprocess.CompletedProcess[str]:
        command = postgres_client_command(
            container,
            db,
            executable,
            extra_args,
            pgpass_path=pgpass_path,
        )
        with transaction or nullcontext():
            return run_command(command, capture_output=True)

    return with_container_pgpass(container, db, operation)


def run_postgres_client_file(
    container: str,
    db: DatabaseConfig,
    executable: str,
    extra_args: list[str],
    *,
    stdin_path: Path | None = None,
    stdout_path: Path | None = None,
    transaction: AbstractContextManager[None] | None = None,
) -> subprocess.CompletedProcess[bytes]:
    def operation(pgpass_path: str) -> subprocess.CompletedProcess[bytes]:
        command = postgres_client_command(
            container,
            db,
            executable,
            extra_args,
            pgpass_path=pgpass_path,
            stdin=stdin_path is not None,
        )
        with transaction or nullcontext():
            return run_command_bytes(command, stdin_path=stdin_path, stdout_path=stdout_path)

    return with_container_pgpass(container, db, operation)


def wait_for_postgres(container: str, db: DatabaseConfig, timeout_seconds: int = 120) -> None:
    deadline = time.time() + timeout_seconds

    def operation(pgpass_path: str) -> None:
        command = postgres_client_command(
            container,
            db,
            "pg_isready",
            [],
            pgpass_path=pgpass_path,
        )
        while time.time() < deadline:
            result = subprocess.run(command, check=False, capture_output=True, text=True)
            if result.returncode == 0:
                return
            time.sleep(2)
        raise ValueError(f"PostgreSQL container {container} did not become ready in time")

    with_container_pgpass(container, db, operation)


def wait_for_postgres_server(container: str, timeout_seconds: int = 120) -> None:
    deadline = time.time() + timeout_seconds
    command = docker_exec_command(container, ["pg_isready"])
    while time.time() < deadline:
        result = subprocess.run(command, check=False, capture_output=True, text=True)
        if result.returncode == 0:
            return
        time.sleep(2)
    raise ValueError(f"PostgreSQL container {container} did not become ready in time")


def psql_scalar(container: str, db: DatabaseConfig, sql: str) -> str:
    result = run_postgres_client_text(container, db, "psql", ["-X", "-tA", "-c", sql])
    return result.stdout.strip()


def psql_json(container: str, db: DatabaseConfig, sql: str) -> Any:
    return json.loads(psql_scalar(container, db, sql) or "null")


def psql_bool(container: str, db: DatabaseConfig, sql: str) -> bool:
    return psql_scalar(container, db, sql).lower() == "t"


def quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def table_content_fingerprint_sql(table_name: str) -> str:
    schema_name, relation_name = table_name.split(".", 1)
    return f"""
SELECT COALESCE(
  (
    SELECT md5(string_agg(row_json, '\n' ORDER BY row_json))
    FROM (
      SELECT to_jsonb(row_data)::text AS row_json
      FROM {quote_identifier(schema_name)}.{quote_identifier(relation_name)} AS row_data
    ) AS fingerprint_rows
  ),
  md5('')
);
"""


def capture_table_content_fingerprints(
    container: str, db: DatabaseConfig, tables: list[str]
) -> dict[str, str]:
    fingerprints: dict[str, str] = {}
    for table_name in tables:
        fingerprints[table_name] = psql_scalar(
            container,
            db,
            table_content_fingerprint_sql(table_name),
        )
    return fingerprints


def capture_schema_fingerprint(container: str, db: DatabaseConfig) -> str:
    return psql_scalar(container, db, SOURCE_SCHEMA_FINGERPRINT_SQL)


def normalize_report(report: dict[str, Any]) -> dict[str, Any]:
    tables = list(cast(list[str], report.get("tables") or []))
    row_counts = dict(cast(dict[str, int], report.get("row_counts") or {}))
    schema_migrations = list(cast(list[int], report.get("schema_migrations") or []))
    sequences = dict(cast(dict[str, dict[str, Any]], report.get("sequences") or {}))
    content_fingerprints = dict(cast(dict[str, str], report.get("content_fingerprints") or {}))
    schema_fingerprint = str(report.get("schema_fingerprint") or "")

    normalized: dict[str, Any] = {
        **report,
        "tables": tables,
        "row_counts": row_counts,
        "schema_migrations": schema_migrations,
        "sequences": sequences,
        "content_fingerprints": content_fingerprints,
        "schema_fingerprint": schema_fingerprint,
    }
    if not schema_migrations and row_counts.get(SCHEMA_MIGRATIONS_TABLE) == 0:
        normalized["tables"] = [
            table_name for table_name in tables if table_name != SCHEMA_MIGRATIONS_TABLE
        ]
        _ = row_counts.pop(SCHEMA_MIGRATIONS_TABLE, None)
        _ = content_fingerprints.pop(SCHEMA_MIGRATIONS_TABLE, None)
    return normalized


def schema_migrations_table_exists(container: str, db: DatabaseConfig) -> bool:
    return psql_bool(
        container,
        db,
        f"SELECT to_regclass('{SCHEMA_MIGRATIONS_TABLE}') IS NOT NULL;",
    )


def schema_migration_version_exists(container: str, db: DatabaseConfig, version: int) -> bool:
    if not schema_migrations_table_exists(container, db):
        return False
    return psql_bool(
        container,
        db,
        f"SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = {version});",
    )


def capture_schema_migrations(container: str, db: DatabaseConfig) -> list[int]:
    if not schema_migrations_table_exists(container, db):
        return []
    return cast(
        list[int],
        psql_json(
            container,
            db,
            "SELECT COALESCE(json_agg(version ORDER BY version), '[]'::json) FROM schema_migrations;",
        ),
    )


def capture_database_report(container: str, db: DatabaseConfig) -> dict[str, Any]:
    tables = cast(list[str], psql_json(container, db, SOURCE_TABLES_SQL))
    return {
        "tables": tables,
        "row_counts": cast(dict[str, int], psql_json(container, db, SOURCE_ROW_COUNTS_SQL)),
        "schema_migrations": capture_schema_migrations(container, db),
        "sequences": cast(dict[str, dict[str, Any]], psql_json(container, db, SOURCE_SEQUENCES_SQL)),
        "content_fingerprints": capture_table_content_fingerprints(container, db, tables),
        "schema_fingerprint": capture_schema_fingerprint(container, db),
    }


def report_has_tables(report: dict[str, Any]) -> bool:
    tables = cast(list[str], normalize_report(report).get("tables") or [])
    return bool(tables)


def reports_match(source_report: dict[str, Any], target_report: dict[str, Any]) -> bool:
    return normalize_report(source_report) == normalize_report(target_report)


def plan_target_action(
    source_report: dict[str, Any],
    target_report: dict[str, Any],
    allow_target_overwrite: bool,
) -> str:
    if not report_has_tables(target_report):
        return "restore"
    if reports_match(source_report, target_report):
        return "noop"
    if allow_target_overwrite:
        return "reset-and-restore"
    raise ValueError(
        "named-volume target database is already non-empty and does not match the legacy source; rerun with ALLOW_TARGET_OVERWRITE=1 only if you intend to replace it"
    )


def assert_runtime_migration_compatibility(container: str, db: DatabaseConfig) -> None:
    # Keep this preflight in lockstep with Database.ensureCompatibleLocalMigrationHistory
    # in internal/database/database.go. The Go runtime remains the compatibility owner;
    # this helper mirrors the fail-fast checks before optionally starting the app stack.
    if schema_migration_version_exists(container, db, 21):
        has_music_channels = psql_bool(
            container,
            db,
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'music_channels');",
        )
        required_music_columns = (
            "id",
            "guild_id",
            "channel_id",
            "config_generation",
            "enabled",
            "created_at",
            "updated_at",
        )
        has_required_music_columns = has_music_channels and all(
            psql_bool(
                container,
                db,
                f"SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'music_channels' AND column_name = '{column}');",
            )
            for column in required_music_columns
        )
        if not has_required_music_columns:
            raise ValueError(
                "restored database would fail current runtime compatibility checks because legacy migration 21 state does not match the current music_channels schema"
            )

    if schema_migration_version_exists(container, db, 16):
        constraint_definition = psql_scalar(
            container,
            db,
            "SELECT COALESCE((SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = to_regclass('public.tts_role_grants') AND conname = 'tts_role_grants_state_check'), '');",
        )
        if "applied_unconfirmed" not in constraint_definition:
            raise ValueError(
                "restored database would fail current runtime compatibility checks because legacy migration 16 state does not match the current constraint definition"
            )

    has_tts_user_voices = psql_bool(
        container,
        db,
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'tts_user_voices');",
    )
    if not has_tts_user_voices:
        return

    has_migration_15 = schema_migration_version_exists(container, db, 15)
    has_voice_column = psql_bool(
        container,
        db,
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'tts_user_voices' AND column_name = 'voice');",
    )
    has_voice_key_column = psql_bool(
        container,
        db,
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'tts_user_voices' AND column_name = 'voice_key');",
    )

    if not has_migration_15:
        if (not has_voice_column) and has_voice_key_column:
            raise ValueError(
                "restored database would fail current runtime compatibility checks because tts_user_voices looks post-migration while schema_migrations does not mark version 15 applied"
            )
        return

    if has_voice_column or (not has_voice_key_column):
        raise ValueError(
            "restored database would fail current runtime compatibility checks because tts_user_voices does not match the post-migration-15 schema shape"
        )


def backup_workspace(backup_root: Path, max_attempts: int = 5) -> Path:
    os.umask(0o077)
    backup_root.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    for _ in range(max_attempts):
        workspace = backup_root / f"poolbot-legacy-db-{timestamp}-{uuid.uuid4().hex[:8]}"
        try:
            workspace.mkdir(parents=False, exist_ok=False)
        except FileExistsError:
            continue
        return workspace
    raise FileExistsError(
        f"failed to create a unique migration backup workspace under {backup_root}"
    )


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def write_text(path: Path, value: str) -> None:
    path.write_text(value, encoding="utf-8")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def create_logical_backup(container: str, db: DatabaseConfig, dump_path: Path) -> None:
    log(f"Creating logical backup at {dump_path}")
    _ = run_postgres_client_file(
        container,
        db,
        "pg_dump",
        ["-Fc", "--no-owner", "--no-privileges"],
        stdout_path=dump_path,
    )


def restore_logical_backup(
    container: str, db: DatabaseConfig, dump_path: Path, replacing_target: TargetReplacement
) -> None:
    log("Restoring logical backup into named-volume target")
    _ = run_postgres_client_file(
        container,
        db,
        "pg_restore",
        [
            "--clean",
            "--if-exists",
            "--no-owner",
            "--no-privileges",
            "--exit-on-error",
            "--single-transaction",
        ],
        stdin_path=dump_path,
        transaction=replacing_target(frozenset()),
    )


def reset_and_restore_logical_backup(
    container: str, db: DatabaseConfig, dump_path: Path, replacing_target: TargetReplacement
) -> None:
    log("Resetting the non-empty named-volume target and restoring the logical backup in one transaction")
    script_path = temporary_restore_script_path()
    try:
        _ = run_command_bytes(
            docker_exec_command(
                container,
                [
                    "pg_restore",
                    "--clean",
                    "--if-exists",
                    "--no-owner",
                    "--no-privileges",
                    "-f",
                    script_path,
                ],
                stdin=True,
            ),
            stdin_path=dump_path,
        )
        _ = run_postgres_client_text(
            container,
            db,
            "psql",
            [
                "-X",
                "-v",
                "ON_ERROR_STOP=1",
                "--single-transaction",
                "-c",
                RESET_TARGET_SQL,
                "-f",
                script_path,
            ],
            transaction=replacing_target(frozenset({PSQL_SCRIPT_ERROR_EXIT_STATUS})),
        )
    finally:
        remove_container_file(container, script_path)


def analyze_database(container: str, db: DatabaseConfig) -> None:
    log("Running ANALYZE on restored database")
    _ = run_postgres_client_text(
        container,
        db,
        "psql",
        ["-X", "-v", "ON_ERROR_STOP=1", "-c", "ANALYZE;"],
    )


def compose_up(project_dir: Path, services: list[str]) -> None:
    _ = run_command([*DOCKER, "compose", "up", "-d", *services], cwd=project_dir)


def announce_container_lifecycle_boundary(workspace: Path) -> None:
    log(
        "Container lifecycle boundary: local poolbot containers may now be stopped, "
        f"removed, and recreated; migration artifacts are preserved at {workspace}"
    )


def choose_postgres_image(version: str) -> str:
    normalized = version.strip()
    if not normalized or any(ch not in "0123456789." for ch in normalized):
        raise ValueError(f"unsupported PG_VERSION contents in legacy data directory: {version!r}")
    major = normalized.split(".", 1)[0]
    return f"postgres:{major}-alpine"


def copy_legacy_snapshot(legacy_data_dir: Path, workspace: Path, image: str) -> Path:
    snapshot_dir = workspace / "legacy-data-snapshot"
    log(f"Copying legacy data directory to snapshot {snapshot_dir} with a Docker-assisted root copy")
    copy_script = """
set -eu
snapshot="$1"
rm -rf "$snapshot"
mkdir -p "$snapshot"
cp -a /legacy/. "$snapshot"/
chown -R postgres:postgres "$snapshot"
"""
    try:
        _ = run_command(
            [
                *DOCKER,
                "run",
                "--rm",
                "-u",
                "0:0",
                "-v",
                f"{legacy_data_dir}:/legacy:ro",
                "-v",
                f"{workspace}:/workspace",
                image,
                "sh",
                "-c",
                copy_script,
                "sh",
                "/workspace/legacy-data-snapshot",
            ],
            capture_output=True,
        )
    except subprocess.CalledProcessError as exc:
        raise ValueError(
            "failed to copy the legacy PostgreSQL data directory with Docker root assistance; "
            "check Docker permissions/rootless bind-mount access or start the legacy container "
            "and rerun the migration from the running-container path"
        ) from exc
    return snapshot_dir


def start_temporary_source_container(snapshot_dir: Path, image: str) -> SourceContainer:
    remove_container_if_present(TEMP_SOURCE_CONTAINER_NAME)
    container_started = False
    try:
        _ = run_command(
            [
                *DOCKER,
                "run",
                "-d",
                "--name",
                TEMP_SOURCE_CONTAINER_NAME,
                "-v",
                f"{snapshot_dir}:{POSTGRES_DATA_DIR}",
                image,
            ],
            capture_output=True,
        )
        container_started = True
        wait_for_postgres_server(TEMP_SOURCE_CONTAINER_NAME)
        payload = inspect_container(TEMP_SOURCE_CONTAINER_NAME)
        if payload is None:
            raise ValueError("temporary legacy PostgreSQL snapshot container failed to start")
        container_id = str(payload.get("Id", ""))
        return SourceContainer(
            id=container_id,
            name=TEMP_SOURCE_CONTAINER_NAME,
            mount_source=snapshot_dir,
            mount_destination=POSTGRES_DATA_DIR,
        )
    except Exception:
        if container_started:
            remove_container_if_present(TEMP_SOURCE_CONTAINER_NAME)
        raise


def resolve_source_container(
    settings: RuntimeSettings, workspace: Path
) -> tuple[SourceContainer, DatabaseConfig, str]:
    inspect_payload = inspect_container(CONTAINER_NAME)
    source_db = settings.source_db
    if legacy_bind_mount_from_inspect(inspect_payload, settings.legacy_data_dir) is not None:
        source_db = resolve_source_db_config(inspect_payload, settings.source_db)
    source_container = source_container_from_inspect(
        inspect_payload, settings.legacy_data_dir
    )
    if source_container is not None:
        return (
            source_container,
            source_db,
            "running-container",
        )

    ensure_legacy_data_dir(settings.legacy_data_dir)
    pg_version = read_legacy_pg_version(settings.legacy_data_dir)
    image = choose_postgres_image(pg_version)
    snapshot_dir = copy_legacy_snapshot(settings.legacy_data_dir, workspace, image)
    return start_temporary_source_container(snapshot_dir, image), source_db, "snapshot-container"


def maybe_start_app_stack(settings: RuntimeSettings) -> bool:
    if not settings.start_after_migrate:
        return False
    log("Starting poolbot_tts and poolbot because START_AFTER_MIGRATE is enabled")
    compose_up(settings.project_dir, ["poolbot_tts", "poolbot"])
    return True


def refuse_unapproved_overwrite_of_running_target(
    settings: RuntimeSettings, source_container: SourceContainer, source_db: DatabaseConfig
) -> None:
    log("Checking the running named-volume target before stopping any container")
    _ = plan_target_action(
        capture_database_report(source_container.name, source_db),
        capture_database_report(CONTAINER_NAME, settings.db),
        settings.allow_target_overwrite,
    )


@contextmanager
def target_replacement(
    app_stack: StoppedAppStack, proven_rollback_exit_statuses: frozenset[int]
) -> Iterator[None]:
    reason_before_transaction = app_stack.left_stopped_reason
    app_stack.left_stopped_reason = TARGET_POSSIBLY_REPLACED_REASON
    try:
        yield
    except subprocess.CalledProcessError as exc:
        if exc.returncode in proven_rollback_exit_statuses:
            app_stack.left_stopped_reason = reason_before_transaction
        raise
    app_stack.left_stopped_reason = TARGET_REPLACED_REASON


def terminate_migration(_signum: int, _frame: FrameType | None) -> None:
    raise MigrationTerminated


def keep_recovering(_signum: int, _frame: FrameType | None) -> None:
    return


def restore_signal_handler(
    signum: int, handler: Callable[[int, FrameType | None], Any] | int | None
) -> None:
    _ = signal.signal(signum, signal.SIG_DFL if handler is None else handler)


@contextmanager
def recovery_shielded_from_signals() -> Iterator[None]:
    handlers_before_recovery = {
        signum: signal.signal(signum, keep_recovering) for signum in RECOVERY_SHIELDED_SIGNALS
    }
    try:
        yield
    finally:
        for signum, handler in handlers_before_recovery.items():
            restore_signal_handler(signum, handler)


def recover_stopped_app_stack(project_dir: Path, app_stack: StoppedAppStack) -> None:
    if app_stack.left_stopped_reason:
        left_stopped = ", ".join(app_stack.containers) or "the app stack"
        log(f"Leaving {left_stopped} stopped because {app_stack.left_stopped_reason}")
        return
    removed_database = [CONTAINER_NAME] if app_stack.running_database_removed else []
    restarted = [*removed_database, *app_stack.containers]
    if not restarted:
        return
    names = ", ".join(restarted)
    log(f"Restarting containers stopped by this run: {names}")
    if app_stack.containers_removed:
        try:
            compose_up(project_dir, restarted)
        except (subprocess.CalledProcessError, OSError) as exc:
            log(f"Could not restart {names}; start them with make docker-up ({exc})")
        return
    for name in app_stack.containers:
        try:
            _ = run_command([*DOCKER, "start", name], capture_output=True)
        except (subprocess.CalledProcessError, OSError) as exc:
            log(f"Could not restart {name}; start it with make docker-up ({exc})")


def migrate_with_app_stack_stopped(
    settings: RuntimeSettings,
    workspace: Path,
    source_container: SourceContainer,
    source_db: DatabaseConfig,
    source_mode: str,
    target_is_live: bool,
    app_stack: StoppedAppStack,
) -> MigrationResult:
    for name in APP_CONTAINER_NAMES:
        stop_container_if_running(name, app_stack.containers.append)

    source_report = capture_database_report(source_container.name, source_db)
    write_json(workspace / "source-report.json", source_report)

    dump_path = workspace / "poolbot-legacy.dump"
    create_logical_backup(source_container.name, source_db, dump_path)
    checksum = sha256_file(dump_path)
    write_text(workspace / "poolbot-legacy.dump.sha256", f"{checksum}  {dump_path.name}\n")

    app_stack.containers_removed = True
    if not target_is_live:
        app_stack.left_stopped_reason = (
            "the named-volume target database was not serving the app stack before this run"
        )
    for name in APP_CONTAINER_NAMES:
        remove_container_if_present(name)
    app_stack.running_database_removed = target_is_live
    remove_container_if_present(CONTAINER_NAME)
    compose_up(settings.project_dir, [CONTAINER_NAME])
    app_stack.running_database_removed = False
    wait_for_postgres(CONTAINER_NAME, settings.db)

    target_before = capture_database_report(CONTAINER_NAME, settings.db)
    write_json(workspace / "target-before-report.json", target_before)
    action = plan_target_action(source_report, target_before, settings.allow_target_overwrite)
    if action == "noop":
        log("Named-volume target already matches the legacy source; nothing to restore")
        assert_runtime_migration_compatibility(CONTAINER_NAME, settings.db)
        started_app_stack = maybe_start_app_stack(settings)
        return MigrationResult(
            workspace=workspace,
            action=action,
            started_app_stack=started_app_stack,
            source_mode=source_mode,
        )

    def replacing_target(proven_rollback_exit_statuses: frozenset[int]) -> AbstractContextManager[None]:
        return target_replacement(app_stack, proven_rollback_exit_statuses)

    if action == "reset-and-restore":
        target_dump_path = workspace / TARGET_BEFORE_OVERWRITE_DUMP_NAME
        create_logical_backup(CONTAINER_NAME, settings.db, target_dump_path)
        target_checksum = sha256_file(target_dump_path)
        write_text(
            workspace / f"{target_dump_path.name}.sha256",
            f"{target_checksum}  {target_dump_path.name}\n",
        )
        reset_and_restore_logical_backup(CONTAINER_NAME, settings.db, dump_path, replacing_target)
    else:
        restore_logical_backup(CONTAINER_NAME, settings.db, dump_path, replacing_target)
    analyze_database(CONTAINER_NAME, settings.db)

    target_after = capture_database_report(CONTAINER_NAME, settings.db)
    write_json(workspace / "target-after-report.json", target_after)
    if not reports_match(source_report, target_after):
        raise ValueError(
            "restored named-volume target does not match the legacy source report; inspect the preserved artifacts before starting the app stack"
        )
    assert_runtime_migration_compatibility(CONTAINER_NAME, settings.db)

    started_app_stack = maybe_start_app_stack(settings)
    return MigrationResult(
        workspace=workspace,
        action=action,
        started_app_stack=started_app_stack,
        source_mode=source_mode,
    )


def perform_migration(settings: RuntimeSettings) -> MigrationResult:
    ensure_host_dependencies()
    ensure_safe_paths(settings)

    workspace = backup_workspace(settings.backup_root)
    log(f"Writing migration artifacts to {workspace}")

    source_container, source_db, source_mode = resolve_source_container(settings, workspace)
    try:
        write_json(
            workspace / "source-container.json",
            {
                "id": source_container.id,
                "name": source_container.name,
                "mount_source": str(source_container.mount_source),
                "mount_destination": source_container.mount_destination,
                "source_db_user": source_db.user,
                "source_db_name": source_db.name,
                "source_mode": source_mode,
            },
        )

        assert_runtime_migration_compatibility(source_container.name, source_db)
        target_is_live = source_mode == "snapshot-container" and named_volume_target_is_running(
            inspect_container(CONTAINER_NAME)
        )
        if target_is_live:
            refuse_unapproved_overwrite_of_running_target(settings, source_container, source_db)

        announce_container_lifecycle_boundary(workspace)
        app_stack = StoppedAppStack(containers=[])
        try:
            return migrate_with_app_stack_stopped(
                settings,
                workspace,
                source_container,
                source_db,
                source_mode,
                target_is_live,
                app_stack,
            )
        except BaseException:
            with recovery_shielded_from_signals():
                recover_stopped_app_stack(settings.project_dir, app_stack)
            raise
    finally:
        if source_mode == "snapshot-container":
            remove_container_if_present(TEMP_SOURCE_CONTAINER_NAME)


def print_success_summary(settings: RuntimeSettings, result: MigrationResult) -> None:
    print()
    print("Legacy database migration completed.")
    print(f"Artifacts: {result.workspace}")
    print(f"Backup dump: {result.workspace / 'poolbot-legacy.dump'}")
    if result.action == "reset-and-restore":
        print(f"Overwritten target dump: {result.workspace / TARGET_BEFORE_OVERWRITE_DUMP_NAME}")
    print(f"Legacy bind mount preserved at: {settings.legacy_data_dir}")
    print(f"Source mode: {result.source_mode}")
    print(f"Migration action: {result.action}")
    if result.started_app_stack:
        print("Current compose stack start was requested and has been triggered.")
    else:
        print("Next step: make docker-up")
        print("Optional one-shot alternative next time: START_AFTER_MIGRATE=1 make migrate-legacy-db")
    print("Do not delete the backup dump or legacy bind-mount data until you verify the current stack.")


def main() -> int:
    args = parse_args()
    settings = resolve_runtime_settings(args)
    sigterm_handler_before_migration = signal.signal(signal.SIGTERM, terminate_migration)
    try:
        result = perform_migration(settings)
    except MigrationTerminated:
        _ = fatal("migration terminated by SIGTERM")
        return SIGTERM_EXIT_STATUS
    except subprocess.CalledProcessError as exc:
        return fatal(called_process_error_message(exc))
    except (ValueError, OSError) as exc:
        return fatal(str(exc))
    finally:
        restore_signal_handler(signal.SIGTERM, sigterm_handler_before_migration)
    print_success_summary(settings, result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
