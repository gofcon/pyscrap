"""Single-connection Neon DB snapshot puller & bucket ETag sync (Scale-to-Zero friendly).

Called once pre-market (``python3 -m app.cli sync-config``) to pull all
active ``api_mst``, ``api_job``, ``etl_job``, ``host_policy``, ``duckdb_view``,
and auto-discovered ``public.user_%`` tables from Neon into
``data/cache/config_snapshot.json`` so the entire day's batches run without
waking Neon again until the end-of-day ``job_log`` flush.

Optionally publishes the snapshot to a private bucket object
(``v3/meta/config_snapshot.json``) and lets remote batch VMs pull updates only
when the remote ETag changes (zero Neon connections, zero SSH).
"""

from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.config.batch_cache import DailyConfigSnapshot, _DEFAULT_CACHE_DIR
from app.storage.object_storage import build_v3_key, get_client, get_target_config

_SAFE_TABLE_RE = re.compile(r"^user_[a-z0-9_]+$")
CONFIG_SNAPSHOT_FILENAME = "config_snapshot.json"


def load_dotenv_into_env(path: Path = Path(".env")) -> None:
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
            v = v[1:-1]
        os.environ.setdefault(k, v)


def _fetchall_dicts(cur, sql: str) -> list[dict[str, Any]]:
    cur.execute(sql)
    cols = [d.name for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def discover_user_tables(cur) -> list[str]:
    """Auto-discover manual ``public.user_%`` base tables in Neon DB."""
    cur.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'public' "
        "AND table_type = 'BASE TABLE' "
        "AND table_name LIKE 'user\\_%' ESCAPE '\\' "
        "ORDER BY table_name"
    )
    tables: list[str] = []
    for (name,) in cur.fetchall():
        tbl = str(name)
        if _SAFE_TABLE_RE.match(tbl):
            tables.append(tbl)
    return tables


def pull_daily_snapshot(
    dsn: str | None = None,
    out_path: Path | None = None,
) -> tuple[DailyConfigSnapshot, Path]:
    """Pull config + auto-discovered ``user_*`` tables from Neon in ONE connection."""
    import psycopg

    conn_dsn = dsn or os.environ["NEON_DATABASE_URL"]
    apis: dict[str, dict[str, Any]] = {}
    api_jobs: dict[str, dict[str, Any]] = {}
    etl_jobs: dict[str, dict[str, Any]] = {}
    host_policies: dict[str, dict[str, Any]] = {}
    duckdb_views: dict[str, dict[str, Any]] = {}
    user_tables: dict[str, list[dict[str, Any]]] = {}

    with psycopg.connect(conn_dsn, connect_timeout=15) as conn:
        with conn.cursor() as cur:
            for row in _fetchall_dicts(
                cur,
                "SELECT api_id, api_name, source_name, domain, protocol, output_type, "
                "status, spec_json, note "
                "FROM api_mst WHERE status <> 'PAUSED' ORDER BY api_id",
            ):
                apis[row["api_id"]] = row

            for row in _fetchall_dicts(
                cur,
                "SELECT job_id, api_id, schedule_tag, run_order, "
                "is_active, snapshot_unit, save_mode, params_json, note "
                "FROM api_job ORDER BY schedule_tag, run_order, job_id",
            ):
                api_jobs[row["job_id"]] = row

            for row in _fetchall_dicts(
                cur,
                "SELECT job_id, schedule_tag, run_order, is_active, "
                "output_layer, target_name, target_buckets, memory_limit, "
                "threads, min_rows, sql_text, note "
                "FROM etl_job ORDER BY schedule_tag, run_order, job_id",
            ):
                etl_jobs[row["job_id"]] = row

            for row in _fetchall_dicts(
                cur,
                "SELECT host_suffix, min_interval_sec, cooldown_sec, note "
                "FROM host_policy ORDER BY host_suffix",
            ):
                host_policies[row["host_suffix"]] = row

            for row in _fetchall_dicts(
                cur,
                "SELECT view_name, sql_text, fallback_sql, is_active, note "
                "FROM duckdb_view WHERE is_active = TRUE ORDER BY view_name",
            ):
                duckdb_views[row["view_name"]] = row

            for tbl in discover_user_tables(cur):
                user_tables[tbl] = _fetchall_dicts(cur, f'SELECT * FROM "{tbl}"')

    snapshot = DailyConfigSnapshot(
        generated_at=datetime.now(timezone.utc).isoformat(),
        apis=apis,
        host_policies=host_policies,
        api_jobs=api_jobs,
        etl_jobs=etl_jobs,
        duckdb_views=duckdb_views,
        user_tables=user_tables,
    )
    saved = snapshot.save(out_path)
    return snapshot, saved


def mirror_user_tables_to_parquet(
    snapshot: DailyConfigSnapshot,
    target_buckets: tuple[str, ...] = ("oci",),
    *,
    targets: tuple[str, ...] | None = None,
    skip_unconfigured_targets: bool = True,
) -> dict[str, dict[str, str]]:
    """Publish manual ``user_*`` tables from snapshot to ``v3/snapshot/<table_name>.parquet``."""
    from app.storage.parquet_writer import publish_parquet_batch

    buckets = targets if targets is not None else target_buckets
    published: dict[str, dict[str, str]] = {}
    for table, rows in snapshot.user_tables.items():
        if not rows:
            continue
        res = publish_parquet_batch(
            rows,
            target_name=table,
            target_date="",
            layer="snapshot",
            target_buckets=buckets,
            skip_unconfigured_targets=skip_unconfigured_targets,
        )
        published[table] = res.uploaded_uris
    return published


def _default_snapshot_path(path: Path | None = None) -> Path:
    return path or (_DEFAULT_CACHE_DIR / CONFIG_SNAPSHOT_FILENAME)


def _etag_sidecar_path(snapshot_path: Path) -> Path:
    return snapshot_path.with_name(f"{snapshot_path.name}.etag")


def _normalize_etag(raw: str | None) -> str:
    return (raw or "").strip().strip('"')


def publish_snapshot_to_bucket(
    snapshot_path: Path | None = None,
    *,
    target: str = "oci",
    prefix: str | None = None,
) -> tuple[str, str]:
    """Upload local ``config_snapshot.json`` to private ``v3/meta/config_snapshot.json``."""
    local = _default_snapshot_path(snapshot_path)
    body = local.read_bytes()
    cfg = get_target_config(target)
    client = get_client(target)
    key = build_v3_key("meta", CONFIG_SNAPSHOT_FILENAME, prefix=prefix)
    resp = client.put_object(
        Bucket=cfg.bucket,
        Key=key,
        Body=body,
        ContentType="application/json; charset=utf-8",
    )
    etag = _normalize_etag((resp or {}).get("ETag"))
    if etag:
        _etag_sidecar_path(local).write_text(etag, encoding="utf-8")
    return f"s3://{cfg.bucket}/{key}", etag


def pull_snapshot_from_bucket(
    out_path: Path | None = None,
    *,
    target: str = "oci",
    prefix: str | None = None,
    force: bool = False,
) -> tuple[DailyConfigSnapshot, Path, bool]:
    """Pull ``v3/meta/config_snapshot.json`` only when the remote ETag changed.

    Returns ``(snapshot, local_path, updated)`` where ``updated=False`` means
    the local snapshot already matched the remote ETag (zero body download).
    """
    local = _default_snapshot_path(out_path)
    sidecar = _etag_sidecar_path(local)
    cfg = get_target_config(target)
    client = get_client(target)
    key = build_v3_key("meta", CONFIG_SNAPSHOT_FILENAME, prefix=prefix)

    head = client.head_object(Bucket=cfg.bucket, Key=key)
    remote_etag = _normalize_etag((head or {}).get("ETag"))
    local_etag = _normalize_etag(sidecar.read_text(encoding="utf-8")) if sidecar.exists() else ""

    if not force and local.exists() and remote_etag and remote_etag == local_etag:
        return DailyConfigSnapshot.load(local), local, False

    obj = client.get_object(Bucket=cfg.bucket, Key=key)
    raw_bytes = obj["Body"].read()
    local.parent.mkdir(parents=True, exist_ok=True)
    tmp = local.with_suffix(".json.tmp")
    tmp.write_bytes(raw_bytes)
    os.replace(tmp, local)
    fetched_etag = _normalize_etag((obj or {}).get("ETag")) or remote_etag
    if fetched_etag:
        sidecar.write_text(fetched_etag, encoding="utf-8")
    return DailyConfigSnapshot.load(local), local, True
