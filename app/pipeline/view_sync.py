"""Bucket-scanning DuckDB view discovery & sync (Neon ``duckdb_view`` + DBeaver SQL).

Scans S3/OCI ``v3/{snapshot,mart,daily,monthly}/`` keys to discover Parquet
targets automatically, builds canonical DuckDB view definitions (including
zero-duplicate ``v_<base>_all`` views whenever both ``monthly`` and ``daily``
exist for the same target), and optionally:
- Upserts discovered views into Neon ``duckdb_view`` (preserving existing
  ``fallback_sql`` / custom ``note`` and never deleting manual/alias views).
- Writes a DBeaver-ready ``scripts/sql/02_duckdb_views.sql`` script.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from app.storage.object_storage import list_keys_with_prefix, v3_prefix

_SAFE_TARGET_RE = re.compile(r"^[a-z0-9_]+$")


@dataclass(frozen=True)
class DiscoveredView:
    view_name: str
    layer: str  # snapshot | mart | daily | monthly | unified
    target_name: str
    sql_text: str
    file_count: int
    note: str


def _daily_view_name(target_name: str) -> str:
    return f"v_{target_name}" if target_name.endswith("_daily") else f"v_{target_name}_daily"


def _monthly_base_name(target_name: str) -> str:
    return target_name[:-6] if target_name.endswith("_daily") else target_name


def _monthly_view_name(target_name: str) -> str:
    return f"v_{_monthly_base_name(target_name)}_monthly"


def _unified_view_name(target_name: str) -> str:
    return f"v_{_monthly_base_name(target_name)}_all"


def _mart_view_name(target_name: str) -> str:
    return target_name if target_name.startswith("mart_") else f"mart_{target_name}"


def build_views_from_keys(
    keys: Iterable[str],
    *,
    prefix: str | None = None,
) -> list[DiscoveredView]:
    """Derive canonical DuckDB views purely from a list of bucket object keys."""
    root = (prefix if prefix is not None else v3_prefix()).strip().strip("/")
    root_prefix = f"{root}/" if root else ""

    snapshot_counts: dict[str, int] = {}
    mart_counts: dict[str, int] = {}
    daily_counts: dict[str, int] = {}
    monthly_counts: dict[str, int] = {}

    for raw_key in keys:
        key = raw_key.lstrip("/")
        if root_prefix:
            if not key.startswith(root_prefix):
                continue
            rel = key[len(root_prefix) :]
        else:
            rel = key
        if not rel.endswith(".parquet"):
            continue

        parts = rel.split("/")
        if len(parts) < 2:
            continue
        layer = parts[0]

        if layer == "snapshot" and len(parts) == 2:
            target = parts[1][:-8]  # strip ".parquet"
            if _SAFE_TARGET_RE.match(target):
                snapshot_counts[target] = snapshot_counts.get(target, 0) + 1
        elif layer == "mart" and len(parts) == 2:
            target = parts[1][:-8]
            if _SAFE_TARGET_RE.match(target):
                mart_counts[target] = mart_counts.get(target, 0) + 1
        elif layer == "daily" and len(parts) >= 3:
            target = parts[1]
            if _SAFE_TARGET_RE.match(target):
                daily_counts[target] = daily_counts.get(target, 0) + 1
        elif layer == "monthly" and len(parts) >= 3:
            target = parts[1]
            if _SAFE_TARGET_RE.match(target):
                monthly_counts[target] = monthly_counts.get(target, 0) + 1

    uri_root = f"s3://${{OCI_BUCKET}}/{root}" if root else "s3://${OCI_BUCKET}"
    views: list[DiscoveredView] = []

    for target in sorted(snapshot_counts):
        views.append(
            DiscoveredView(
                view_name=target,
                layer="snapshot",
                target_name=target,
                sql_text=f"SELECT * FROM read_parquet('{uri_root}/snapshot/{target}.parquet')",
                file_count=snapshot_counts[target],
                note=f"자동 스캔 스냅샷 뷰 (v3/snapshot/{target}.parquet)",
            )
        )

    for target in sorted(mart_counts):
        views.append(
            DiscoveredView(
                view_name=_mart_view_name(target),
                layer="mart",
                target_name=target,
                sql_text=f"SELECT * FROM read_parquet('{uri_root}/mart/{target}.parquet')",
                file_count=mart_counts[target],
                note=f"자동 스캔 분석 마트 뷰 (v3/mart/{target}.parquet)",
            )
        )

    for target in sorted(daily_counts):
        views.append(
            DiscoveredView(
                view_name=_daily_view_name(target),
                layer="daily",
                target_name=target,
                sql_text=(
                    f"SELECT * FROM read_parquet('{uri_root}/daily/{target}/**/*.parquet', "
                    "hive_partitioning = true, union_by_name = true)"
                ),
                file_count=daily_counts[target],
                note=f"자동 스캔 일별 정제 뷰 (v3/daily/{target}/)",
            )
        )

    for target in sorted(monthly_counts):
        views.append(
            DiscoveredView(
                view_name=_monthly_view_name(target),
                layer="monthly",
                target_name=target,
                sql_text=(
                    f"SELECT * FROM read_parquet('{uri_root}/monthly/{target}/**/*.parquet', "
                    "hive_partitioning = true, union_by_name = true)"
                ),
                file_count=monthly_counts[target],
                note=f"자동 스캔 월별 아카이브 뷰 (v3/monthly/{target}/)",
            )
        )

    # Unified monthly + recent daily zero-duplicate views
    for target in sorted(set(daily_counts) & set(monthly_counts)):
        m_view = _monthly_view_name(target)
        d_view = _daily_view_name(target)
        views.append(
            DiscoveredView(
                view_name=_unified_view_name(target),
                layer="unified",
                target_name=target,
                sql_text=(
                    f"WITH m AS (SELECT * FROM {m_view}), "
                    f"d AS (SELECT * EXCLUDE (dt) FROM {d_view}) "
                    "SELECT * FROM m UNION ALL "
                    "SELECT * FROM d WHERE d.ym NOT IN (SELECT DISTINCT ym FROM m)"
                ),
                file_count=monthly_counts[target] + daily_counts[target],
                note=f"자동 생성 월별+일별 통합 뷰 ({m_view} + {d_view})",
            )
        )

    return views


def scan_bucket_views(
    *,
    target: str = "oci",
    prefix: str | None = None,
) -> list[DiscoveredView]:
    """List Parquet keys across ``v3/{snapshot,mart,daily,monthly}/`` and build views."""
    root = (prefix if prefix is not None else v3_prefix()).strip().strip("/")
    keys: list[str] = []
    for layer in ("snapshot", "mart", "daily", "monthly"):
        layer_prefix = f"{root}/{layer}/" if root else f"{layer}/"
        keys.extend(list_keys_with_prefix(layer_prefix, target=target))
    return build_views_from_keys(keys, prefix=root)


def apply_views_to_neon(
    views: list[DiscoveredView],
    *,
    dsn: str | None = None,
) -> int:
    """Idempotently upsert discovered views into Neon ``duckdb_view``.

    Preserves existing ``fallback_sql`` and custom ``note`` values on conflict,
    and never deletes hand-authored alias or ``raw_clean`` views.
    """
    if not views:
        return 0
    import psycopg

    conn_dsn = dsn or os.environ["NEON_DATABASE_URL"]
    sql = """
        INSERT INTO duckdb_view (view_name, sql_text, fallback_sql, is_active, note)
        VALUES (%(view_name)s, %(sql_text)s, NULL, TRUE, %(note)s)
        ON CONFLICT (view_name) DO UPDATE SET
            sql_text   = EXCLUDED.sql_text,
            is_active  = TRUE,
            note       = COALESCE(duckdb_view.note, EXCLUDED.note),
            updated_at = now()
    """
    rows = [
        {"view_name": v.view_name, "sql_text": v.sql_text, "note": v.note}
        for v in views
    ]
    with psycopg.connect(conn_dsn, connect_timeout=15) as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, rows)
        conn.commit()
    return len(rows)


def render_dbeaver_views_sql(
    views: list[DiscoveredView],
    *,
    bucket: str = "<BUCKET>",
    extra_views: list[dict[str, Any]] | None = None,
) -> str:
    """Render a standalone DBeaver DuckDB view setup SQL file."""
    lines: list[str] = [
        "-- ============================================================================",
        "-- pyscrap v3: 자동 생성 DBeaver DuckDB 뷰 정의 (sync-views CLI)",
        "--",
        "-- 배치 내장 DuckDB(Neon duckdb_view)와 1:1 동일 이름으로 생성된다.",
        "-- <BUCKET> 을 실제 버킷명으로 치환(또는 --bucket 옵션 지정) 후 실행한다.",
        "-- ============================================================================",
        "",
        "-- [최초 1회] S3 시크릿 등록 예시:",
        "-- INSTALL httpfs; LOAD httpfs;",
        "-- CREATE OR REPLACE PERSISTENT SECRET oci_s3 (",
        "--     TYPE S3, KEY_ID '<OCI_ACCESS_KEY>', SECRET '<OCI_SECRET_KEY>',",
        "--     REGION '<OCI_REGION>', ENDPOINT '<NS>.compat.objectstorage.<REGION>.oraclecloud.com',",
        f"--     SCOPE 's3://{bucket}', URL_STYLE 'path', USE_SSL true",
        "-- );",
        "",
    ]

    sections = [
        ("snapshot", "[1] v3/snapshot — 금융 마스터 · 수기 미러 · 누적 스냅샷"),
        ("mart", "[2] v3/mart — 분석 · 통합 마트"),
        ("daily", "[3] v3/daily — 일별 정제 시계열"),
        ("monthly", "[4] v3/monthly — 월별 Compaction 아카이브"),
        ("unified", "[5] 월별 + 최근 일별 통합 뷰 (중복 0)"),
    ]
    seen: set[str] = set()
    for layer, title in sections:
        group = [v for v in views if v.layer == layer]
        if not group:
            continue
        lines.append(f"-- {'-' * 76}")
        lines.append(f"-- {title}")
        lines.append(f"-- {'-' * 76}")
        for v in group:
            seen.add(v.view_name)
            rendered_sql = v.sql_text.replace("${OCI_BUCKET}", bucket)
            lines.append(f"CREATE OR REPLACE VIEW {v.view_name} AS")
            lines.append(f"{rendered_sql};")
            lines.append("")

    if extra_views:
        extras = [ev for ev in extra_views if ev.get("view_name") not in seen]
        if extras:
            lines.append(f"-- {'-' * 76}")
            lines.append("-- [6] 추가 별칭 / raw_clean 뷰 (Neon duckdb_view)")
            lines.append(f"-- {'-' * 76}")
            for ev in extras:
                rendered_sql = str(ev["sql_text"]).replace("${OCI_BUCKET}", bucket)
                lines.append(f"CREATE OR REPLACE VIEW {ev['view_name']} AS")
                lines.append(f"{rendered_sql};")
                lines.append("")

    return "\n".join(lines).rstrip() + "\n"


def write_dbeaver_views_sql(
    views: list[DiscoveredView],
    out_path: Path,
    *,
    bucket: str = "<BUCKET>",
    extra_views: list[dict[str, Any]] | None = None,
) -> Path:
    sql_text = render_dbeaver_views_sql(views, bucket=bucket, extra_views=extra_views)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(sql_text, encoding="utf-8")
    return out_path
