-- ============================================================================
-- pyscrap v3: 팀 공유용 DBeaver DuckDB 뷰 정의 (Neon duckdb_view 와 1:1 동일 이름)
--
-- 배치 내장 DuckDB(duckdb_view / 04_duckdb_views_seed.sql)와 뷰 이름을 완전히
-- 일치시켜, DBeaver 에서 작성·검증한 SQL 을 수정 없이 그대로 api_job.params_json
-- 또는 etl_job.sql_text 에 복사해 쓸 수 있다.
--
-- 사용 절차 (팀원별 PC에서 최초 1회):
--   1. DBeaver -> New Connection -> DuckDB -> 로컬 파일 경로 지정
--      (예: ~/pyscrap_analytics.duckdb)
--   2. 아래 SECRET 블록에 본인 OCI(또는 R2) 키를 채워 1회 실행
--      (시크릿은 ~/.duckdb/stored_secrets/ 에 저장되며 .duckdb 파일에 안 들어감)
--   3. <BUCKET> 을 실제 버킷명으로 바꾼 뒤 아래 VIEW 섹션 실행
-- ============================================================================

-- ----------------------------------------------------------------------------
-- [최초 1회] S3 시크릿 등록 (1차 정본: OCI / 2차 서빙: Cloudflare R2)
-- ----------------------------------------------------------------------------
-- INSTALL httpfs;
-- LOAD httpfs;
--
-- CREATE OR REPLACE PERSISTENT SECRET oci_s3 (
--     TYPE S3,
--     KEY_ID    '<OCI_ACCESS_KEY>',
--     SECRET    '<OCI_SECRET_KEY>',
--     REGION    '<OCI_REGION>',
--     ENDPOINT  '<OCI_NAMESPACE>.compat.objectstorage.<OCI_REGION>.oraclecloud.com',
--     SCOPE     's3://<OCI_BUCKET>',
--     URL_STYLE 'path',
--     USE_SSL   true
-- );
--
-- -- 2단계: Cloudflare R2 버킷 추가 시
-- CREATE OR REPLACE PERSISTENT SECRET r2_s3 (
--     TYPE S3,
--     KEY_ID    '<R2_ACCESS_KEY>',
--     SECRET    '<R2_SECRET_KEY>',
--     REGION    'auto',
--     ENDPOINT  '<ACCOUNT_ID>.r2.cloudflarestorage.com',
--     SCOPE     's3://<R2_BUCKET>',
--     URL_STYLE 'path',
--     USE_SSL   true
-- );
--
-- -- 선택: Neon DB 수기 테이블(user_*) 실시간 조인이 필요할 때만
-- INSTALL postgres;
-- LOAD postgres;
-- ATTACH 'postgresql://<USER>:<PASS>@<HOST>-pooler.neon.tech/<DB>?sslmode=require'
--     AS neon (TYPE POSTGRES, READ_ONLY);

-- ----------------------------------------------------------------------------
-- [0] 구 네이밍(v_mst_* 등) 정리 (멱등)
-- ----------------------------------------------------------------------------
DROP VIEW IF EXISTS v_mst_etf;
DROP VIEW IF EXISTS v_mst_fuopt;
DROP VIEW IF EXISTS v_mst_bond;
DROP VIEW IF EXISTS v_mst_stock;
DROP VIEW IF EXISTS v_meta_maturity;
DROP VIEW IF EXISTS v_stock_index_his;
DROP VIEW IF EXISTS v_user_etf;
DROP VIEW IF EXISTS v_src_code;

-- ----------------------------------------------------------------------------
-- [1] v3/snapshot — 금융 마스터 · 수기 미러 · 누적 기준 스냅샷
--     (Neon duckdb_view 와 이름 1:1 동일)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW mst_etf AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/mst_etf.parquet');

CREATE OR REPLACE VIEW mst_fuopt AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/mst_fuopt.parquet');

CREATE OR REPLACE VIEW mst_bond AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/mst_bond.parquet');

CREATE OR REPLACE VIEW mst_stock AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/mst_stock.parquet');

CREATE OR REPLACE VIEW meta_maturity AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/meta_maturity.parquet');

CREATE OR REPLACE VIEW stock_index_his AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/stock_index_his.parquet');

CREATE OR REPLACE VIEW v_k2i_atm AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/v_k2i_atm.parquet');

CREATE OR REPLACE VIEW mst_code AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/mst_code.parquet');

CREATE OR REPLACE VIEW user_etf AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/user_etf.parquet');

-- user_code / user_code_map 은 Neon 에 1행 이상 입력 + sync-config 미러링 후 실행
-- CREATE OR REPLACE VIEW user_code AS
-- SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/user_code.parquet');
--
-- CREATE OR REPLACE VIEW user_code_map AS
-- SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/user_code_map.parquet');

CREATE OR REPLACE VIEW user_krx_index AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/user_krx_index.parquet');

CREATE OR REPLACE VIEW user_index AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/user_index.parquet');

CREATE OR REPLACE VIEW user_fuopt_info AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/user_fuopt_info.parquet');

CREATE OR REPLACE VIEW krx_index_mst AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/user_krx_index.parquet');

CREATE OR REPLACE VIEW mst_index AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/user_index.parquet');

CREATE OR REPLACE VIEW meta_fuopt_info AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/user_fuopt_info.parquet');

CREATE OR REPLACE VIEW ksd_bond_no_detail AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/ksd_bond_no_detail.parquet');

CREATE OR REPLACE VIEW src_code AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/src_code.parquet');

CREATE OR REPLACE VIEW krx_isin_srch AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/krx_isin_srch.parquet');

CREATE OR REPLACE VIEW ksd_bond_info AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/ksd_bond_info.parquet');

CREATE OR REPLACE VIEW isin_bond_info AS
SELECT * FROM read_parquet('s3://<BUCKET>/v3/snapshot/isin_bond_info.parquet');

-- 아래 1개는 raw_clean 최초 적재 후 실행
-- CREATE OR REPLACE VIEW ksd_kacd_code AS
-- SELECT * FROM read_parquet('s3://<BUCKET>/v3/raw_clean/ksd_kacd_code/**/*.parquet', union_by_name = true);

-- ----------------------------------------------------------------------------
-- [2] v3/daily — 일별 정제 시계열 (Hive 파티션 ym / dt 자동 프루닝)
--     (최초 일별 파일 적재 후 실행 · Neon duckdb_view 와 이름 1:1 동일)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_kis_futopt_chart_daily AS
SELECT * FROM read_parquet(
    's3://<BUCKET>/v3/daily/kis_futopt_chart/**/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW v_kis_futopt_price_daily AS
SELECT * FROM read_parquet(
    's3://<BUCKET>/v3/daily/kis_futopt_price/**/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW v_kis_futopt_price1_daily AS
SELECT * FROM read_parquet(
    's3://<BUCKET>/v3/daily/kis_futopt_price1/**/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW v_krx_opt_daily AS
SELECT * FROM read_parquet(
    's3://<BUCKET>/v3/daily/krx_opt_daily/**/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW v_krx_etf_daily AS
SELECT * FROM read_parquet(
    's3://<BUCKET>/v3/daily/krx_etf_daily/**/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW v_ace_etf_pdf_daily AS
SELECT * FROM read_parquet(
    's3://<BUCKET>/v3/daily/ace_etf_pdf/**/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

-- ----------------------------------------------------------------------------
-- [3] v3/monthly — 월별 정렬 Compaction 아카이브 (Hive 파티션 ym 자동 프루닝)
--     (최초 월별 파일 적재 후 실행 · Neon duckdb_view 와 이름 1:1 동일)
-- ----------------------------------------------------------------------------
CREATE OR REPLACE VIEW v_kis_futopt_chart_monthly AS
SELECT * FROM read_parquet(
    's3://<BUCKET>/v3/monthly/kis_futopt_chart/**/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW v_kis_futopt_price_monthly AS
SELECT * FROM read_parquet(
    's3://<BUCKET>/v3/monthly/kis_futopt_price/**/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

CREATE OR REPLACE VIEW v_krx_opt_monthly AS
SELECT * FROM read_parquet(
    's3://<BUCKET>/v3/monthly/krx_opt_daily/**/*.parquet',
    hive_partitioning = true,
    union_by_name = true
);

-- 참고: 월별 아카이브가 1개 이상 쌓인 뒤 과거(monthly) + 당월(daily)을
-- 일 데이터 삭제 없이 중복 0으로 합쳐 보고 싶을 때 사용하는 패턴:
-- CREATE OR REPLACE VIEW v_kis_futopt_chart_all AS
-- WITH m AS (SELECT * FROM v_kis_futopt_chart_monthly),
--      d AS (SELECT * EXCLUDE (dt) FROM v_kis_futopt_chart_daily)
-- SELECT * FROM m
-- UNION ALL
-- SELECT * FROM d WHERE d.ym NOT IN (SELECT DISTINCT ym FROM m);
