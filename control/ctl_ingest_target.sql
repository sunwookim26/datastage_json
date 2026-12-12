-- =====================================================================================
-- 적재 대상 제어 테이블 (Iceberg, Presto 로 생성/조회)
--   RAW 파이프라인이 이 테이블을 읽어 대상 목록을 만들고 테이블별로 루프를 돈다.
--   테이블 추가/제외는 JSON 수정 없이 이 테이블의 행만 바꾸면 된다.
-- =====================================================================================
CREATE SCHEMA IF NOT EXISTS iceberg_data.meta;

CREATE TABLE IF NOT EXISTS iceberg_data.meta.ctl_ingest_target (
    ctl_id         varchar,   -- 고유 키: {src_system}.{src_schema}.{src_object}
    src_system     varchar,   -- 원천 시스템 코드 (파이프라인 단위). 예) ORA_SALES, VEEVA
    src_kind       varchar,   -- DBMS | API
    src_dbms       varchar,   -- oracle | mssql | db2 | mysql | veeva  (증분 조건 리터럴 형식 결정)
    src_schema     varchar,   -- 원천 스키마 (API 는 빈 값)
    src_object     varchar,   -- 원천 테이블 / Vault 객체명
    src_columns    varchar,   -- API 전용: VQL SELECT 필드 목록 (콤마 구분)
    tgt_schema     varchar,   -- 타겟 스키마. 예) raw
    tgt_table      varchar,   -- 타겟 테이블. 규칙: {src_system 소문자}__{src_object 소문자}
    load_type      varchar,   -- FULL | INCR
    incr_column    varchar,   -- INCR 기준 컬럼 (원천/타겟 동일 이름)
    extract_where  varchar,   -- 추가 추출 조건 (원천 문법). 없으면 NULL
    iceberg_ddl    varchar,   -- CREATE TABLE IF NOT EXISTS ... (type_converting 결과 + 감사 컬럼)
    load_order     integer,   -- 루프 순서
    use_yn         varchar,   -- Y | N
    updated_at     timestamp(6),
    updated_by     varchar
)
WITH (format = 'PARQUET');

-- 예시 행 ------------------------------------------------------------------------------
INSERT INTO iceberg_data.meta.ctl_ingest_target VALUES
(
    'ORA_SALES.SALES.TB_ORDER', 'ORA_SALES', 'DBMS', 'oracle', 'SALES', 'TB_ORDER', NULL,
    'raw', 'ora_sales__tb_order', 'INCR', 'UPD_DTM', NULL,
    'CREATE TABLE IF NOT EXISTS iceberg_data.raw.ora_sales__tb_order (
    order_id decimal(12,0),
    order_no varchar,
    cust_id decimal(10,0),
    order_amt decimal(18,2),
    order_stat varchar,
    order_dtm timestamp,
    upd_dtm timestamp,
    _load_dt date,
    _load_ts timestamp,
    _src_system varchar
)
WITH (
    format = ''PARQUET'',
    partitioning = ARRAY[''_load_dt'']
)',
    10, 'Y', current_timestamp, 'init'
),
(
    'ORA_SALES.SALES.TB_CUSTOMER', 'ORA_SALES', 'DBMS', 'oracle', 'SALES', 'TB_CUSTOMER', NULL,
    'raw', 'ora_sales__tb_customer', 'FULL', NULL, NULL,
    'CREATE TABLE IF NOT EXISTS iceberg_data.raw.ora_sales__tb_customer (
    cust_id decimal(10,0),
    cust_nm varchar,
    cust_grade varchar,
    region_cd varchar,
    reg_dtm timestamp,
    _load_dt date,
    _load_ts timestamp,
    _src_system varchar
)
WITH (
    format = ''PARQUET'',
    partitioning = ARRAY[''_load_dt'']
)',
    20, 'Y', current_timestamp, 'init'
),
(
    'VEEVA..product__v', 'VEEVA', 'API', 'veeva', '', 'product__v',
    'id, name__v, generic_name__c, status__v, created_date__v, modified_date__v',
    'raw', 'veeva__product__v', 'INCR', 'modified_date__v', NULL,
    'CREATE TABLE IF NOT EXISTS iceberg_data.raw.veeva__product__v (
    id varchar,
    name__v varchar,
    generic_name__c varchar,
    status__v varchar,
    created_date__v varchar,
    modified_date__v varchar,
    _load_dt date,
    _load_ts timestamp,
    _src_system varchar
)
WITH (
    format = ''PARQUET'',
    partitioning = ARRAY[''_load_dt'']
)',
    10, 'Y', current_timestamp, 'init'
);
