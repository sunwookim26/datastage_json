-- =====================================================================================
-- 적재 실행 로그 (파이프라인의 'log' 노드가 테이블마다 1행씩 기록)
--   check-run 노드가 run_id 기준으로 FAIL 건수를 세서 파이프라인 최종 성공/실패를 결정한다.
-- =====================================================================================
CREATE TABLE IF NOT EXISTS iceberg_data.meta.ctl_ingest_log (
    run_id     varchar,      -- 파이프라인 실행 ID
    ctl_id     varchar,
    _load_dt   date,
    status     varchar,      -- SUCCESS | FAIL
    message    varchar,
    logged_at  timestamp(6)
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['_load_dt']
);

-- 자주 쓰는 조회 --------------------------------------------------------------------------
-- 오늘 실패한 테이블
-- SELECT ctl_id, message FROM iceberg_data.meta.ctl_ingest_log
--  WHERE _load_dt = current_date AND status = 'FAIL' ORDER BY logged_at;

-- 테이블별 마지막 성공일
-- SELECT ctl_id, max(_load_dt) AS last_success FROM iceberg_data.meta.ctl_ingest_log
--  WHERE status = 'SUCCESS' GROUP BY ctl_id ORDER BY 2;
