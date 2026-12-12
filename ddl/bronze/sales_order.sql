-- bronze.sales_order : raw 주문(TB_ORDER) + raw 고객(TB_CUSTOMER) 조인 결과
-- DS_BRZ_SALES_ORDER 가 order_id 기준 MERGE 로 적재한다 (같은 날 재실행해도 중복 없음).
CREATE SCHEMA IF NOT EXISTS iceberg_data.bronze;

CREATE TABLE IF NOT EXISTS iceberg_data.bronze.sales_order (
    order_id        decimal(12,0),     -- PK
    order_no        varchar,
    order_dtm       timestamp,
    order_ym        varchar,           -- 파생: yyyyMM
    order_amt       decimal(18,2),     -- NULL → 0
    order_stat      varchar,
    cust_id         decimal(10,0),
    cust_nm         varchar,           -- 고객 미존재 시 NULL
    cust_grade      varchar,           -- 고객 미존재/NULL → 'UNKNOWN'
    region_cd       varchar,
    cust_match_yn   varchar,           -- 고객 조인 성공 여부 Y/N
    _src_load_dt    date,              -- 원천 raw 적재일
    _brz_load_ts    timestamp          -- bronze 적재 시각
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['order_ym']
);
