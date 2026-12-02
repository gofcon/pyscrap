"""Migrate existing Oracle v2 config + manual reference tables to Neon v3
(and optionally export derived financial masters to OCI bucket ``v3/ref/*.parquet``).

Read-only against Oracle v2 (never mutates Oracle). Default mode is dry-run:
validates every transformed ``api_mst`` row through ``app.config.spec.ApiSpec`` and
prints exact counts before touching Neon or S3.

Usage::

    python scripts/migrate_v2_to_v3.py                        # dry-run (validate only)
    python scripts/migrate_v2_to_v3.py --apply                # upsert into Neon DB
    python scripts/migrate_v2_to_v3.py --export-ref-parquet   # export mst_* -> v3/ref/*.parquet
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config.spec import ApiSpec, ScrapeJobSpec

# Migrated from app.scrapers.dynamic._HOST_INTERVALS into Neon host_policy
DEFAULT_HOST_POLICIES: list[tuple[str, float, int, str]] = [
    ("seibro.or.kr", 0.5, 600, "KSD SEIBRO 웹화면 (2 req/s)"),
    ("isin.krx.co.kr", 0.5, 600, "KRX 표준코드 화면"),
    ("data-dbg.krx.co.kr", 0.3, 600, "KRX 오픈API (일 10,000건 한도 보호)"),
    ("data.krx.co.kr", 1.0, 600, "KRX 데이터마켓 (1분 115건 차단 실측 반영)"),
    ("samsungfund.com", 0.5, 600, "삼성자산운용 KODEX"),
    ("aceetf.co.kr", 0.5, 600, "한국투자신탁운용 ACE"),
    ("soletf.co.kr", 0.5, 600, "신한자산운용 SOL"),
    ("plusetf.co.kr", 0.5, 600, "한화자산운용 PLUS"),
    ("riseetf.co.kr", 0.5, 600, "KB자산운용 RISE"),
    ("hanaroetf.com", 0.5, 600, "NH-Amundi HANARO"),
    ("kiwoometf.com", 0.5, 600, "키움자산운용"),
    ("timeetf.co.kr", 0.5, 600, "타임폴리오자산운용"),
    ("investments.miraeasset.com", 0.5, 600, "미래에셋자산운용 TIGER"),
]

# Tables whose v2 ORM inherited MdcRecordBase (comma numbers & '-' -> NULL)
_MDC_TABLES = frozenset({
    "krx_index_daily", "krx_etf_list", "krx_etf_pdf", "krx_deriv_expyy",
})

# Tables/APIs whose v2 ORM used EtfPdfDateMixin (std_dt digits only)
_ETF_PDF_DATE_APIS = frozenset({
    "ACE_ETF_PDF", "TIGER_ETF_PDF", "KB_ETF_PDF", "NH_ETF_PDF",
    "KIWOOM_ETF_PDF", "TIME_ETF_PDF", "SOL_ETF_PDF", "PLUS_ETF_PDF",
})

# Hand-maintained tables copied from Oracle v2 -> Neon public schema (user_* unified naming)
# Key = Neon target table name, value = (oracle_source_table, columns, pk_columns)
MANUAL_TABLES: dict[str, tuple[str, list[str], list[str]]] = {
    "user_etf": (
        "user_etf",
        ["isu_cd", "amc", "amc_etf_cd", "description", "updated_at"],
        ["isu_cd"],
    ),
    "user_code": (
        "mst_code",
        ["code_group", "code", "code_nm", "parent_code", "sort_order", "description", "updated_at"],
        ["code_group", "code"],
    ),
    "user_code_map": (
        "user_code_map",
        ["table_name", "column_name", "code_value", "code_group", "code", "note", "updated_at"],
        ["table_name", "column_name", "code_value"],
    ),
    "user_krx_index": (
        "krx_index_mst",
        [
            "ind_tp_cd", "idx_ind_cd", "idx_nm", "idx_eng_nm", "mid_clss_cd",
            "bas_tm", "annc_tm", "bas_idx", "calc_cycle", "calc_tm",
            "compst_isu_cnt", "mv_id", "description", "updated_at",
        ],
        ["ind_tp_cd", "idx_ind_cd"],
    ),
    "user_index": (
        "mst_index",
        [
            "mv_id", "idx_nm", "idx_eng_nm", "bas_tm", "annc_tm",
            "bas_idx", "kis_short_cd", "description", "updated_at",
        ],
        ["mv_id"],
    ),
    "user_fuopt_info": (
        "meta_fuopt_info",
        [
            "prod_type", "ul_code", "ul_nm", "krx_idx_nm", "mv_id",
            "cont_mult", "code_key", "exp_dow", "exp_week",
            "krx_prod_ids", "kis_info_types", "description", "updated_at",
        ],
        ["prod_type", "ul_code"],
    ),
}

# Derived financial masters & auxiliary state exported from Oracle v2 -> OCI bucket v3/ref/*.parquet
DERIVED_REF_TABLES: list[str] = [
    "mst_etf",
    "mst_fuopt",
    "mst_bond",
    "mst_stock",
    "meta_maturity",
    "stock_index_his",
    "user_etf",
    "krx_index_mst",
    "mst_index",
    "meta_fuopt_info",
    "ksd_bond_no_detail",
    "src_code",
]


def _load_dotenv_file(path: Path = Path(".env")) -> None:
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


def _as_json(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, (dict, list)):
        return val
    if hasattr(val, "read"):
        val = val.read()
    if isinstance(val, (bytes, bytearray)):
        val = val.decode("utf-8")
    if isinstance(val, str):
        return json.loads(val)
    return val


def _as_str(val: Any) -> str | None:
    if val is None:
        return None
    if hasattr(val, "read"):
        val = val.read()
    return str(val)


def convert_api_mst_row(row: dict[str, Any]) -> dict[str, Any]:
    """Convert one Oracle v2 ``api_mst`` dict into a validated Neon v3 row."""
    api_id = str(row["api_id"])
    protocol = (row.get("protocol") or "HTTP").upper()
    response_type = (row.get("response_type") or "auto").lower()
    record_map = _as_json(row.get("record_map_json")) or {}
    options = _as_json(row.get("options_json")) or {}
    parse_json = _as_json(row.get("parse_json")) or {}
    session_json = _as_json(row.get("session_json")) or {}
    staging_json = _as_json(row.get("staging_json")) or {}
    merge_fields = _as_json(row.get("merge_fields_json")) or {}
    persist_env = _as_json(row.get("persist_env_json")) or {}
    pagination = _as_json(row.get("pagination_json"))
    job_key_params = _as_json(row.get("job_key_params")) or []
    row_stamp = _as_json(row.get("row_stamp_json")) or {}
    is_repeated = bool(row.get("is_repeated"))
    snapshot_col = row.get("snapshot_column")

    # Determine output_type:
    # - session response OR OAuth persist_env-only token refresh -> AUTH (0 bucket outputs)
    # - binary response -> FILE
    # - otherwise -> PARQUET
    if response_type == "session" or (persist_env and api_id.upper().startswith("KIS_TOKEN_REFRESH")):
        output_type = "AUTH"
    elif response_type == "binary":
        output_type = "FILE"
    else:
        output_type = "PARQUET"

    # Multi-selector ordering: prefer non-'api_rst' typed table first
    # (e.g. KIS_FUTOPT_CHART {'output1': 'api_rst', 'output2': 'kis_futopt_chart'} -> output2 first)
    ordered_selectors: list[tuple[str, str]] = []
    if record_map:
        named = [(sel, str(tbl)) for sel, tbl in record_map.items() if str(tbl) != "api_rst"]
        unnamed = [(sel, str(tbl)) for sel, tbl in record_map.items() if str(tbl) == "api_rst"]
        if named:
            ordered_selectors.extend(named)
            for idx, (sel, _) in enumerate(unnamed):
                suffix = "_meta" if idx == 0 else f"_meta_{idx + 1}"
                ordered_selectors.append((sel, f"{api_id.lower()}{suffix}"))
        else:
            for idx, (sel, _) in enumerate(unnamed):
                tgt = api_id.lower() if idx == 0 else f"{api_id.lower()}_meta_{idx}"
                ordered_selectors.append((sel, tgt))
    else:
        ordered_selectors.append((".", api_id.lower()))

    # Map v2 empty options -> v3 ValidationSpec.empty_policy
    if options.get("empty_keeps_previous"):
        empty_policy = "keep_previous"
    elif options.get("empty_is_pending"):
        empty_policy = "pending"
    else:
        empty_policy = "succeed"

    def _merge_for(selector: str) -> dict[str, str]:
        if isinstance(merge_fields, dict):
            sub = merge_fields.get(selector)
            if isinstance(sub, dict):
                return {str(k): str(v) for k, v in sub.items()}
        return {}

    def _cleanse_for(target_name: str) -> dict[str, Any]:
        wildcard_filters: list[str] = ["strip", "blank_to_null"]
        if target_name in _MDC_TABLES:
            wildcard_filters.extend(["dash_to_null", "strip_comma"])
        rules: dict[str, list[str]] = {"*": wildcard_filters}
        if api_id in _ETF_PDF_DATE_APIS:
            rules["std_dt"] = ["digits_only"]
        return {"lowercase_keys": True, "rules": rules}

    outputs: list[dict[str, Any]] = []
    if output_type == "FILE":
        staging_clean: dict[str, Any] = {}
        file_target = str(staging_json.get("group") or ordered_selectors[0][1]).lower()
        if staging_json.get("name"):
            staging_clean["name"] = staging_json["name"]
        if staging_json.get("unzip"):
            staging_clean["unzip"] = bool(staging_json["unzip"])
        outputs.append(
            {
                "selector": ".",
                "target_name": file_target,
                "layer": "binary",
                "target_buckets": ["oci"],
                "staging": staging_clean,
            }
        )
    elif output_type == "PARQUET":
        for idx, (sel, tgt) in enumerate(ordered_selectors):
            out_dict: dict[str, Any] = {
                "selector": sel,
                "target_name": tgt,
                "layer": "raw_clean",
                "target_buckets": ["oci"],
                "merge_fields": _merge_for(sel),
                "row_stamp": row_stamp,
                "cleanse": _cleanse_for(tgt),
                "validation": {"empty_policy": empty_policy},
            }
            if is_repeated and snapshot_col and idx == 0:
                out_dict["snapshot_column"] = snapshot_col
            outputs.append(out_dict)

    engine_dict: dict[str, Any] = {
        "request": {
            "method": row.get("method"),
            "url": row["api_url"],
            "headers": _as_json(row.get("header_json")) or {},
            "payload_type": row.get("payload_type"),
            "payload_json": _as_json(row.get("payload_json")),
            "payload_xml": _as_str(row.get("payload_xml")),
            "behavior": _as_json(row.get("behavior_json")),
        },
        "response": {
            "response_type": response_type if response_type != "" else "auto",
            "parse": parse_json,
            "persist_env": persist_env,
        },
        "execution": {
            "job_key_params": job_key_params,
            "is_repeated": is_repeated,
        },
        "session": {k: v for k, v in session_json.items()
                    if k in ("login", "logged_out", "blocked", "expect", "state")},
        "pacing": {
            k: float(options[k])
            for k in ("min_interval_sec", "page_delay_sec", "timeout_sec")
            if options.get(k) is not None
        },
        "outputs": outputs,
    }

    if pagination:
        engine_dict["pagination"] = pagination

    validated = ApiSpec.model_validate({"engine": engine_dict, "ext": {}})

    return {
        "api_id": api_id,
        "api_name": row["api_name"],
        "source_name": row["source_name"],
        "domain": row.get("domain"),
        "protocol": protocol,
        "output_type": output_type,
        "status": "ACTIVE",
        "spec_json": validated.model_dump(mode="json", by_alias=True, exclude_none=True),
        "note": row.get("note"),
    }


def convert_axis_sql_to_duckdb(sql: str) -> str:
    """Translate Oracle-isms in v2 ``cartesian_param_json`` SQL axes to DuckDB SQL."""
    s = sql.strip()

    # 1. KRX_DERIV_INFO_DAILY: SELECT ... FROM dual UNION ALL ... -> VALUES (...)
    if "FROM dual" in s and "UNION ALL" in s and "KRDRV" in s:
        codes = re.findall(r"'(KRDRV[A-Z0-9]+)'", s)
        if codes:
            vals = ", ".join(f"('{c}')" for c in codes)
            return f"SELECT c, c FROM (VALUES {vals}) AS t(c)"

    # 2. KRX_ISIN_SRCH_HIST: odcivarchar2list + CONNECT BY LEVEL + ROWNUM
    if "odcivarchar2list" in s and "CONNECT BY LEVEL" in s:
        prefixes = re.findall(r"'(KR[0-9A-Z])'", s)
        plist = ", ".join(f"'{p}'" for p in prefixes)
        return (
            "SELECT p.code, CAST(y.yr AS VARCHAR) || '-01-01' AS grnt_from, "
            "CAST(y.yr AS VARCHAR) || '-12-31' AS grnt_to "
            f"FROM (SELECT UNNEST([{plist}]) AS code) p "
            "CROSS JOIN (SELECT UNNEST(range(2011, 2027)) AS yr) y "
            "ORDER BY y.yr, p.code LIMIT 400"
        )

    # 3. ISIN_BOND_INFO_DAILY: replace v2 api_job lookup with isin_bond_info parquet view
    if "api_job" in s and "ISIN_BOND_INFO_" in s:
        return (
            "SELECT m.isin FROM mst_bond m "
            "WHERE m.isin IS NOT NULL "
            "AND NOT EXISTS (SELECT 1 FROM isin_bond_info b WHERE b.isin = m.isin) "
            "ORDER BY m.first_seen DESC, m.issu_dt DESC NULLS LAST LIMIT 2000"
        )

    # 4. General Oracle -> DuckDB replacements
    # TRUNC(CAST(SYSTIMESTAMP AT TIME ZONE 'Asia/Seoul' AS DATE)) -> CAST(strptime('${TARGET_DATE}', '%Y%m%d') AS DATE)
    s = re.sub(
        r"TRUNC\s*\(\s*CAST\s*\(\s*SYSTIMESTAMP\s+AT\s+TIME\s+ZONE\s+'Asia/Seoul'\s+AS\s+DATE\s*\)\s*\)",
        "CAST(strptime('${TARGET_DATE}', '%Y%m%d') AS DATE)",
        s,
        flags=re.IGNORECASE,
    )
    # SELECT TO_CHAR(CAST(SYSTIMESTAMP AT TIME ZONE 'Asia/Seoul' AS DATE) - N, 'YYYYMMDD') FROM dual
    s = re.sub(
        r"SELECT\s+TO_CHAR\s*\(\s*CAST\s*\(\s*SYSTIMESTAMP\s+AT\s+TIME\s+ZONE\s+'Asia/Seoul'\s+AS\s+DATE\s*\)\s*-\s*(\d+)\s*,\s*'YYYYMMDD'\s*\)\s*FROM\s+dual",
        r"SELECT strftime(CAST(strptime('${TARGET_DATE}', '%Y%m%d') AS DATE) - INTERVAL '\1 days', '%Y%m%d')",
        s,
        flags=re.IGNORECASE,
    )
    # TO_CHAR(col, 'YYYYMMDD') -> strftime(CAST(col AS DATE), '%Y%m%d')
    s = re.sub(
        r"TO_CHAR\s*\(\s*([\w.]+)\s*,\s*'YYYYMMDD'\s*\)",
        r"strftime(CAST(\1 AS DATE), '%Y%m%d')",
        s,
        flags=re.IGNORECASE,
    )
    # mat_date >= CAST(...) -> CAST(mat_date AS DATE) >= CAST(...)
    s = re.sub(
        r"\bmat_date\s*>=\s*CAST\(strptime",
        "CAST(mat_date AS DATE) >= CAST(strptime",
        s,
    )
    # SELECT <cols> FROM ( <inner> ) WHERE ROWNUM <= N  -> <inner> LIMIT N
    m_rn = re.match(
        r"^\s*SELECT\s+[\w,\s]+\s+FROM\s*\(\s*(.+?)\s*\)\s*WHERE\s+ROWNUM\s*<=\s*(\d+)\s*$",
        s,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if m_rn:
        s = f"{m_rn.group(1).strip()} LIMIT {m_rn.group(2)}"
    # Standalone FROM dual -> drop FROM dual
    s = re.sub(r"\s+FROM\s+dual\b", "", s, flags=re.IGNORECASE)
    return s


def convert_builder_row(row: dict[str, Any]) -> dict[str, Any]:
    """Convert one Oracle v2 ``api_job_builder`` row into a Neon v3 ``api_job``."""
    raw_params = _as_json(row.get("cartesian_param_json")) or {}
    params: dict[str, Any] = {}
    for k, v in raw_params.items():
        if isinstance(v, dict) and "db" in v and isinstance(v["db"], str):
            params[k] = {**v, "db": convert_axis_sql_to_duckdb(v["db"])}
        else:
            params[k] = v
    save_mode = row.get("save_mode") or "overwrite"
    spec = ScrapeJobSpec.model_validate({"params": params, "save_mode": save_mode})
    return {
        "job_id": str(row["build_id"]),
        "api_id": str(row["api_id"]),
        "schedule_tag": row.get("schedule_tag") or "daily",
        "run_order": 100,
        "is_active": bool(row.get("is_active")),
        "snapshot_unit": row.get("snapshot_unit"),
        "save_mode": spec.save_mode,
        "params_json": spec.params,
        "note": row.get("note"),
    }


def _connect_oracle():
    import oracledb

    kwargs: dict[str, Any] = {
        "user": os.environ["ORACLE_USER"],
        "password": os.environ["ORACLE_PASSWORD"],
        "dsn": os.environ["ORACLE_DSN"],
    }
    wallet_dir = os.environ.get("ORACLE_WALLET_DIR")
    if wallet_dir:
        kwargs["config_dir"] = wallet_dir
        kwargs["wallet_location"] = wallet_dir
        kwargs["wallet_password"] = os.environ.get("ORACLE_WALLET_PASSWORD")
    return oracledb.connect(**kwargs)


def _fetch_oracle_dicts(conn, sql: str) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(sql)
        cols = [d[0].lower() for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def _upsert_neon(neon_dsn: str, apis: list[dict], jobs: list[dict], manual_data: dict[str, list[dict]]) -> None:
    import psycopg

    with psycopg.connect(neon_dsn, connect_timeout=15) as conn:
        with conn.cursor() as cur:
            # 1. api_mst
            cur.executemany(
                """
                INSERT INTO api_mst (
                    api_id, api_name, source_name, domain, protocol,
                    output_type, status, spec_json, note
                ) VALUES (
                    %(api_id)s, %(api_name)s, %(source_name)s, %(domain)s, %(protocol)s,
                    %(output_type)s, %(status)s, %(spec_json)s::jsonb, %(note)s
                )
                ON CONFLICT (api_id) DO UPDATE SET
                    api_name = EXCLUDED.api_name,
                    source_name = EXCLUDED.source_name,
                    domain = EXCLUDED.domain,
                    protocol = EXCLUDED.protocol,
                    output_type = EXCLUDED.output_type,
                    spec_json = EXCLUDED.spec_json,
                    note = EXCLUDED.note,
                    updated_at = now()
                """,
                [{**r, "spec_json": json.dumps(r["spec_json"], ensure_ascii=False)} for r in apis],
            )
            # 2. api_job
            cur.executemany(
                """
                INSERT INTO api_job (
                    job_id, api_id, schedule_tag, run_order,
                    is_active, snapshot_unit, save_mode, params_json, note
                ) VALUES (
                    %(job_id)s, %(api_id)s, %(schedule_tag)s, %(run_order)s,
                    %(is_active)s, %(snapshot_unit)s, %(save_mode)s, %(params_json)s::jsonb, %(note)s
                )
                ON CONFLICT (job_id) DO UPDATE SET
                    api_id = EXCLUDED.api_id,
                    schedule_tag = EXCLUDED.schedule_tag,
                    is_active = EXCLUDED.is_active,
                    snapshot_unit = EXCLUDED.snapshot_unit,
                    save_mode = EXCLUDED.save_mode,
                    params_json = EXCLUDED.params_json,
                    note = EXCLUDED.note,
                    updated_at = now()
                """,
                [{**r, "params_json": json.dumps(r["params_json"], ensure_ascii=False)} for r in jobs],
            )
            # 3. host_policy
            cur.executemany(
                """
                INSERT INTO host_policy (host_suffix, min_interval_sec, cooldown_sec, note)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (host_suffix) DO UPDATE SET
                    min_interval_sec = EXCLUDED.min_interval_sec,
                    cooldown_sec = EXCLUDED.cooldown_sec,
                    note = EXCLUDED.note,
                    updated_at = now()
                """,
                DEFAULT_HOST_POLICIES,
            )
            # 4. manual ref tables
            for table, (_, cols, pk_cols) in MANUAL_TABLES.items():
                rows = manual_data.get(table, [])
                if not rows:
                    continue
                col_list = ", ".join(cols)
                val_list = ", ".join(f"%({c})s" for c in cols)
                pk_list = ", ".join(pk_cols)
                upd_cols = [c for c in cols if c not in pk_cols]
                upd_list = ", ".join(f"{c} = EXCLUDED.{c}" for c in upd_cols)
                sql = (
                    f"INSERT INTO {table} ({col_list}) VALUES ({val_list}) "
                    f"ON CONFLICT ({pk_list}) DO UPDATE SET {upd_list}"
                )
                cur.executemany(sql, rows)
        conn.commit()


def _export_ref_parquets(ora_conn, targets: tuple[str, ...] = ("oci",)) -> None:
    from app.storage.parquet_writer import publish_parquet_batch

    for table in DERIVED_REF_TABLES:
        try:
            rows = _fetch_oracle_dicts(ora_conn, f"SELECT * FROM {table}")
        except Exception as exc:
            print(f"  [SKIP] {table}: {exc}")
            continue
        if not rows:
            print(f"  [EMPTY] {table}: 0 rows, skipped")
            continue
        res = publish_parquet_batch(
            rows,
            target_name=table,
            target_date="",
            layer="snapshot",
            targets=targets,
        )
        print(f"  [EXPORTED] {table}: {res.row_count:,} rows -> {res.uploaded_uris}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Migrate Oracle v2 config & manual data to Neon v3")
    parser.add_argument("--apply", action="store_true", help="Write validated rows into Neon DB")
    parser.add_argument(
        "--export-ref-parquet",
        action="store_true",
        help="Also export derived financial masters (mst_*) from Oracle v2 -> OCI v3/ref/*.parquet",
    )
    args = parser.parse_args()

    _load_dotenv_file()

    print("Connecting to Oracle v2 (read-only)...")
    ora = _connect_oracle()
    try:
        raw_apis = _fetch_oracle_dicts(ora, "SELECT * FROM api_mst ORDER BY api_id")
        raw_builders = _fetch_oracle_dicts(ora, "SELECT * FROM api_job_builder ORDER BY build_id")

        apis = [convert_api_mst_row(r) for r in raw_apis]
        jobs = [convert_builder_row(r) for r in raw_builders]

        manual_data: dict[str, list[dict[str, Any]]] = {}
        for table, (ora_table, cols, _) in MANUAL_TABLES.items():
            try:
                manual_data[table] = _fetch_oracle_dicts(ora, f"SELECT {', '.join(cols)} FROM {ora_table}")
            except Exception as exc:
                print(f"  [WARN] manual table {table} ({ora_table}) skipped: {exc}")
                manual_data[table] = []

        print("\n=== Migration Summary (validated via Pydantic ApiSpec / ScrapeJobSpec) ===")
        print(f"  api_mst        : {len(apis):>5} rows")
        print(f"  api_job        : {len(jobs):>5} rows (active={sum(1 for j in jobs if j['is_active'])})")
        print(f"  host_policy    : {len(DEFAULT_HOST_POLICIES):>5} rows")
        for table, rows in manual_data.items():
            print(f"  {table:<15}: {len(rows):>5} rows")

        if args.apply:
            neon_dsn = os.environ["NEON_DATABASE_URL"]
            print("\nApplying upsert to Neon DB...")
            _upsert_neon(neon_dsn, apis, jobs, manual_data)
            print("Neon DB migration complete.")
        else:
            print("\nDry-run only. Pass --apply to write to Neon DB.")

        if args.export_ref_parquet:
            print("\nExporting derived financial masters to v3/ref/*.parquet...")
            _export_ref_parquets(ora)
    finally:
        ora.close()


if __name__ == "__main__":
    main()
