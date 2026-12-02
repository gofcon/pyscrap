"""Idempotent live Neon DB migration for pyscrap v3 Phase 4.

Performs (in a single transaction when ``--apply`` is passed):
1. Renames Neon manual tables to unified ``user_*`` naming
   (``mst_code`` -> ``user_code``, ``krx_index_mst`` -> ``user_krx_index``,
   ``mst_index`` -> ``user_index``, ``meta_fuopt_info`` -> ``user_fuopt_info``)
   and updates ``v_code_map``.
2. Migrates ``api_mst``:
   - ``sink_type`` -> ``output_type`` (``PARQUET`` | ``FILE`` | ``AUTH``)
   - Converts ``KIS_TOKEN_REFRESH*`` to ``output_type='AUTH'`` (0 bucket Parquet writes)
   - Drops unused ``schema_version`` column
   - Rewrites every ``spec_json`` into Input(single) -> ``outputs[]`` format,
     validating 100% of rows via Pydantic ``ApiSpec`` before committing.
3. Migrates ``etl_job``:
   - ``targets`` -> ``target_buckets``
   - Expands ``output_layer`` CHECK constraint to include ``'mart'``
4. Re-applies ``scripts/sql/03_etl_jobs_seed.sql`` and ``scripts/sql/04_duckdb_views_seed.sql``.

Usage::

    python3 scripts/migrate_v3_phase4.py          # dry-run (reads Neon, validates all specs)
    python3 scripts/migrate_v3_phase4.py --apply  # executes migration atomically in Neon
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config.neon_sync import load_dotenv_into_env
from app.config.spec import ApiSpec

_TABLE_RENAMES: tuple[tuple[str, str], ...] = (
    ("mst_code", "user_code"),
    ("krx_index_mst", "user_krx_index"),
    ("mst_index", "user_index"),
    ("meta_fuopt_info", "user_fuopt_info"),
)

_EXT_V2_LEFTOVERS = frozenset({"v2_record_map", "multi_selector_map"})


def resolve_new_output_type(api_id: str, old_type: str, spec_json: dict[str, Any]) -> str:
    raw = (old_type or "PARQUET").upper()
    if raw == "SESSION":
        return "AUTH"
    if raw == "BINARY":
        return "FILE"
    if raw in ("AUTH", "FILE"):
        return raw
    engine = spec_json.get("engine") or {}
    extract = engine.get("extract") or {}
    response = engine.get("response") or {}
    persist_env = extract.get("persist_env") or response.get("persist_env") or {}
    if persist_env and api_id.upper().startswith("KIS_TOKEN_REFRESH"):
        return "AUTH"
    return "PARQUET"


def transform_spec_json_v4(
    api_id: str,
    new_output_type: str,
    spec_json: dict[str, Any],
) -> dict[str, Any]:
    """Convert a v3 pre-Phase4 ``spec_json`` dict to Phase 4 ``outputs[]`` format and validate."""
    old_engine = dict(spec_json.get("engine") or {})
    old_ext = dict(spec_json.get("ext") or {})
    new_ext = {k: v for k, v in old_ext.items() if k not in _EXT_V2_LEFTOVERS}

    # Already migrated shape -> clean & re-validate
    if "outputs" in old_engine and "extract" not in old_engine and "sink" not in old_engine:
        if new_output_type == "AUTH":
            old_engine["outputs"] = []
        validated = ApiSpec.model_validate({"engine": old_engine, "ext": new_ext})
        return validated.model_dump(mode="json", by_alias=True, exclude_none=True)

    extract = dict(old_engine.get("extract") or {})
    cleanse = dict(old_engine.get("cleanse") or {})
    contract = dict(old_engine.get("contract") or {})
    sink = dict(old_engine.get("sink") or {})

    is_repeated = bool(sink.get("is_repeated", False))
    snapshot_col = sink.get("snapshot_column") if is_repeated else None
    job_key_params = list(sink.get("job_key_params") or [])
    row_stamp = dict(sink.get("row_stamp") or {})
    target_buckets = list(sink.get("target_buckets") or sink.get("targets") or ["oci"])

    response_dict: dict[str, Any] = {
        "response_type": extract.get("response_type") or "auto",
        "parse": dict(extract.get("parse") or {}),
        "persist_env": dict(extract.get("persist_env") or {}),
    }
    if extract.get("encoding"):
        response_dict["encoding"] = extract["encoding"]

    execution_dict: dict[str, Any] = {
        "job_key_params": job_key_params,
        "is_repeated": is_repeated,
    }

    outputs: list[dict[str, Any]] = []
    if new_output_type == "FILE":
        staging_raw = dict(sink.get("staging") or {})
        file_target = str(
            staging_raw.get("group") or sink.get("target_name") or api_id.lower()
        ).lower()
        staging_clean: dict[str, Any] = {}
        if staging_raw.get("name"):
            staging_clean["name"] = staging_raw["name"]
        if staging_raw.get("unzip"):
            staging_clean["unzip"] = bool(staging_raw["unzip"])
        outputs.append(
            {
                "selector": ".",
                "target_name": file_target,
                "layer": "binary",
                "target_buckets": target_buckets,
                "staging": staging_clean,
            }
        )
    elif new_output_type == "PARQUET":
        primary_selector = extract.get("selector") or "."
        primary_target = str(sink.get("target_name") or api_id.lower())
        primary_layer = sink.get("layer") or "raw_clean"
        primary_out: dict[str, Any] = {
            "selector": primary_selector,
            "target_name": primary_target,
            "layer": primary_layer,
            "target_buckets": target_buckets,
            "merge_fields": dict(extract.get("merge_fields") or {}),
            "row_stamp": row_stamp,
            "cleanse": cleanse or {"lowercase_keys": True, "rules": {"*": ["strip", "blank_to_null"]}},
            "validation": contract or {"empty_policy": "succeed"},
        }
        if snapshot_col:
            primary_out["snapshot_column"] = snapshot_col
        outputs.append(primary_out)

        extra_selectors = extract.get("extra_selectors") or {}
        for extra_sel, extra_tgt in extra_selectors.items():
            outputs.append(
                {
                    "selector": str(extra_sel),
                    "target_name": str(extra_tgt),
                    "layer": primary_layer,
                    "target_buckets": target_buckets,
                    "merge_fields": {},
                    "row_stamp": row_stamp,
                    "cleanse": cleanse or {"lowercase_keys": True, "rules": {"*": ["strip", "blank_to_null"]}},
                    "validation": contract or {"empty_policy": "succeed"},
                }
            )

    new_engine: dict[str, Any] = {
        "request": dict(old_engine.get("request") or {}),
        "response": response_dict,
        "execution": execution_dict,
        "session": dict(old_engine.get("session") or {}),
        "pacing": dict(old_engine.get("pacing") or {}),
        "outputs": outputs,
    }
    if old_engine.get("pagination"):
        new_engine["pagination"] = dict(old_engine["pagination"])

    validated = ApiSpec.model_validate({"engine": new_engine, "ext": new_ext})
    return validated.model_dump(mode="json", by_alias=True, exclude_none=True)


def _column_exists(cur, table: str, column: str) -> bool:
    cur.execute(
        "SELECT 1 FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = %s AND column_name = %s",
        (table, column),
    )
    return cur.fetchone() is not None


def _table_exists(cur, table: str) -> bool:
    cur.execute(
        "SELECT 1 FROM information_schema.tables "
        "WHERE table_schema = 'public' AND table_type = 'BASE TABLE' AND table_name = %s",
        (table,),
    )
    return cur.fetchone() is not None


def _drop_check_constraints_referencing(cur, table: str, col_fragment: str) -> list[str]:
    cur.execute(
        """
        SELECT c.conname
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = 'public'
          AND t.relname = %s
          AND c.contype = 'c'
          AND pg_get_constraintdef(c.oid) ILIKE %s
        """,
        (table, f"%{col_fragment}%"),
    )
    dropped: list[str] = []
    for (conname,) in cur.fetchall():
        cur.execute(f'ALTER TABLE "{table}" DROP CONSTRAINT "{conname}"')
        dropped.append(conname)
    return dropped


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Migrate Neon DB schema & spec_json to v3 Phase 4")
    parser.add_argument("--apply", action="store_true", help="Commit migration to Neon DB (default: dry-run)")
    args = parser.parse_args(argv)

    load_dotenv_into_env()
    dsn = os.environ["NEON_DATABASE_URL"]
    root_dir = Path(__file__).resolve().parents[1]
    etl_seed_sql = (root_dir / "scripts/sql/03_etl_jobs_seed.sql").read_text(encoding="utf-8")
    views_seed_sql = (root_dir / "scripts/sql/04_duckdb_views_seed.sql").read_text(encoding="utf-8")

    import psycopg

    with psycopg.connect(dsn, connect_timeout=15) as conn:
        with conn.cursor() as cur:
            has_sink_type = _column_exists(cur, "api_mst", "sink_type")
            has_schema_ver = _column_exists(cur, "api_mst", "schema_version")
            type_col = "sink_type" if has_sink_type else "output_type"
            has_etl_targets = _column_exists(cur, "etl_job", "targets")

            cur.execute(f"SELECT api_id, {type_col}, spec_json FROM api_mst ORDER BY api_id")
            api_rows = cur.fetchall()

            planned_apis: list[tuple[str, str, str, dict[str, Any]]] = []
            counts_by_type: dict[str, int] = {}
            multi_output_apis: list[tuple[str, list[str]]] = []

            for api_id, old_type, raw_spec in api_rows:
                spec_dict = raw_spec if isinstance(raw_spec, dict) else json.loads(raw_spec)
                new_type = resolve_new_output_type(api_id, old_type, spec_dict)
                new_spec = transform_spec_json_v4(api_id, new_type, spec_dict)
                planned_apis.append((api_id, old_type, new_type, new_spec))
                counts_by_type[new_type] = counts_by_type.get(new_type, 0) + 1
                outs = new_spec["engine"].get("outputs") or []
                if len(outs) > 1:
                    multi_output_apis.append((api_id, [o["target_name"] for o in outs]))

            pending_renames = [
                (old, new)
                for old, new in _TABLE_RENAMES
                if _table_exists(cur, old) and not _table_exists(cur, new)
            ]

            print("=== Phase 4 Migration Plan (100% ApiSpec validated) ===")
            print(f"  api_mst rows validated : {len(planned_apis)} -> {counts_by_type}")
            print(f"  multi-output APIs      : {multi_output_apis}")
            print(f"  api_mst.sink_type      : {'RENAME -> output_type' if has_sink_type else 'already output_type'}")
            print(f"  api_mst.schema_version : {'DROP' if has_schema_ver else 'already dropped'}")
            print(f"  etl_job.targets        : {'RENAME -> target_buckets' if has_etl_targets else 'already target_buckets'}")
            print(f"  manual table renames   : {pending_renames or 'none (already user_*)'}")

            if not args.apply:
                print("\nDry-run complete (0 changes written). Pass --apply to execute.")
                return 0

            # --- Apply atomically in a single transaction ---
            # 1. Rename manual tables + update v_code_map
            if pending_renames:
                cur.execute("DROP VIEW IF EXISTS v_code_map")
                for old_tbl, new_tbl in pending_renames:
                    cur.execute(f'ALTER TABLE "{old_tbl}" RENAME TO "{new_tbl}"')
            cur.execute(
                """
                CREATE OR REPLACE VIEW v_code_map AS
                SELECT p.table_name, p.column_name, p.code_value,
                       p.code_group, p.code, m.code_nm, m.parent_code, m.sort_order
                  FROM user_code_map p
                  LEFT JOIN user_code m
                         ON m.code_group = p.code_group AND m.code = p.code
                """
            )

            # 2. Alter api_mst schema + migrate all rows
            _drop_check_constraints_referencing(cur, "api_mst", "sink_type")
            _drop_check_constraints_referencing(cur, "api_mst", "output_type")
            if has_sink_type:
                cur.execute("ALTER TABLE api_mst RENAME COLUMN sink_type TO output_type")
            if has_schema_ver:
                cur.execute("ALTER TABLE api_mst DROP COLUMN schema_version")

            for api_id, _, new_type, new_spec in planned_apis:
                cur.execute(
                    "UPDATE api_mst SET output_type = %s, spec_json = %s::jsonb WHERE api_id = %s",
                    (new_type, json.dumps(new_spec, ensure_ascii=False), api_id),
                )

            cur.execute(
                "ALTER TABLE api_mst ADD CONSTRAINT api_mst_output_type_check "
                "CHECK (output_type IN ('PARQUET', 'FILE', 'AUTH'))"
            )

            # 3. Alter etl_job schema
            if has_etl_targets:
                cur.execute("ALTER TABLE etl_job RENAME COLUMN targets TO target_buckets")
            _drop_check_constraints_referencing(cur, "etl_job", "output_layer")
            cur.execute(
                "ALTER TABLE etl_job ADD CONSTRAINT etl_job_output_layer_check "
                "CHECK (output_layer IN ('snapshot', 'daily', 'monthly', 'mart'))"
            )

            # 4. Re-apply ETL jobs & DuckDB views seeds
            cur.execute(etl_seed_sql)
            cur.execute(views_seed_sql)

        conn.commit()
    print("\nPhase 4 live Neon migration committed successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
