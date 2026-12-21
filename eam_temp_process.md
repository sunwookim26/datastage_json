# EAM 전체 적재 진행 순서 (임시 처리)

EAM(Maximo) 테이블 3개로 파이프라인 적재까지 성공한 상태에서, 89개 전체를 돌리기 전에 할 일입니다. 위에서부터 순서대로 진행합니다.

| 순서 | 할 일 | 바꾸는 곳 |
|---|---|---|
| [1](#1-fail_log-테이블-만들기) | `fail_log` 테이블 만들기 | DBeaver |
| [2](#2-한국-시각-만들기-파이프라인-bash) | 한국 시각 만들기 | 1번·2번 Bash |
| [3](#3-etl이-한국-시각을-받게-하기) | ETL이 한국 시각을 받게 하기 | ETL 파라미터, Transformer |
| [4](#4-같은-날짜-delete) | 같은 날짜 DELETE | Presto 노드 이전 SQL |
| [5](#5-run-datastage-job-노드-연결) | job 노드 연결 | Run DataStage job |
| [6](#6-3개로-다시-시험) | 3개로 다시 시험 | 실행 + DBeaver |
| [7](#7-실패-처리) | 실패 처리 | 기록 노드 2개, 링크 조건, 오류 정책 |
| [8](#8-실패-시험) | 실패 시험 | 메타에 가짜 테이블 |
| [9](#9-89개-전체-실행) | 89개 전체 실행 | 메타 `use_yn` |

현재 구조:

```
[1] Bash: 테이블 목록 → [Loop] → [2] Bash: 테이블 정보 → [3] Run DataStage job
```

---

## 1. fail_log 테이블 만들기

```sql
CREATE TABLE IF NOT EXISTS raw_struct.temp.fail_log (
    base_dt     date,           -- 배치 기준일 (KST)
    src_sys_cd  varchar,        -- 원천 시스템 (예: eam)
    tgt_tbl     varchar,        -- 실패한 테이블
    fail_step   varchar,        -- 실패한 단계 (table_info / job)
    err_msg     varchar,        -- 오류 내용 (받을 수 있는 만큼)
    job_run_id  varchar,        -- DataStage 실행 ID (job 단계 실패일 때)
    fail_dtm    timestamp(6)    -- 기록 시각 (KST)
) WITH (format = 'PARQUET');
```

## 2. 한국 시각 만들기 (파이프라인 Bash)

DataStage 런타임 시계가 UTC라서, 한국 시각을 파이프라인 Bash에서 만들어 넘깁니다. `TZ=KST-9 date`를 쓰므로 서버 시간대 설정과 상관없이 한국 시각이 나옵니다.

| 값 | 만드는 곳 | 이유 |
|---|---|---|
| `base_dt` (`2026-12-21`) | **1번 Bash (Loop 밖)**, 배치당 한 번 | 자정을 넘겨 돌아도 89개 테이블이 같은 날짜로 묶이게 |
| `ld_dtm` (`2026-12-21 19:30:15`) | **2번 Bash (Loop 안)**, 테이블마다 | 실제 적재 시각에 가깝게 |

### 2-1. 1번 Bash (테이블 목록)

1. 스크립트를 [`pipeline/1_meta_list.sh`](pipeline/1_meta_list.sh) 최신 내용으로 **통째로 다시 붙여넣기** → 맨 위 인증서만 다시 바꾸기
2. 출력 변수 추가: `base_dt` (String)

로그에 `base_dt=2026-12-21`이 찍히면 됩니다. 출력 변수를 빠뜨리면 `출력 변수 base_dt 를 추가하세요`가 나옵니다.

### 2-2. 2번 Bash (테이블 정보)

1. 스크립트를 [`pipeline/2_table_info.sh`](pipeline/2_table_info.sh) 최신 내용으로 **통째로 다시 붙여넣기** → 인증서만 다시 바꾸기
2. 출력 변수 추가: `ld_dtm` (String)

로그에 `ld_dtm=2026-12-21 19:30:15`처럼 찍히면 됩니다.

## 3. ETL이 한국 시각을 받게 하기

### 3-1. flow 파라미터 추가 (모두 String, 기본값 없음)

| 이름 | 값 예시 |
|---|---|
| `p_base_dt` | `2026-12-21` |
| `p_ld_dtm` | `2026-12-21 19:30:15` |

### 3-2. Transformer derivation 변경

| 컬럼 | 지금 | 바꿀 것 |
|---|---|---|
| `btch_id` | `DSJobRunId` | 그대로 |
| `base_dt` | `StringToDate(DSJobStartDate, "%yyyy-%mm-%dd")` | `StringToDate(p_base_dt, "%yyyy-%mm-%dd")` |
| `ld_dtm` | `CurrentTimestampMS()` | `StringToTimestamp(p_ld_dtm, "%yyyy-%mm-%dd %hh:%nn:%ss")` |
| `src_sys_cd` | `src_sys_cd` | 그대로 |

expression 편집기의 파라미터 목록에서 골라 넣습니다.

## 4. 같은 날짜 DELETE

Presto 노드의 **이전 SQL** ("이전 SQL (노드)" 아님):

```sql
DELETE FROM raw_struct.#tgt_schema#.#tgt_tbl#
WHERE base_dt = DATE '#p_base_dt#'
```

- 적재 전에 그 테이블의 같은 날짜 데이터를 지우므로, 같은 날 몇 번을 돌려도 마지막 실행 결과만 남습니다.
- `base_dt`가 파티션 컬럼이라 그 날짜 파티션만 지워져 가볍습니다.
- 오늘 이미 쌓인 데이터(`base_dt` = 오늘)도 다음 실행 때 지워지고 새로 들어갑니다.

3·4번을 마치면 **저장 → 컴파일**.

## 5. Run DataStage job 노드 연결

job 노드를 다시 열면 파라미터가 2개 늘어나 있습니다.

| 파라미터 | 값 |
|---|---|
| `p_base_dt` | 다른 노드에서 선택 → **1번 Bash** → `base_dt` |
| `p_ld_dtm` | 다른 노드에서 선택 → **2번 Bash** → `ld_dtm` |
| 나머지 6개 | 그대로 |

1번 Bash가 선택 목록에 안 나오면(Loop 밖 노드라서) 알려주세요. 2번 Bash에서 넘겨받아 다시 내보내는 방식으로 바꾸면 됩니다.

## 6. 3개로 다시 시험

파이프라인을 **두 번** 실행합니다. 매번 확인:

```sql
SELECT base_dt, min(ld_dtm), max(ld_dtm), count(*)
FROM raw_struct.eam.테이블명
GROUP BY base_dt;
```

- [ ] `base_dt`가 오늘 한국 날짜
- [ ] `ld_dtm`이 한국 시각 (실행한 시각과 비슷)
- [ ] 두 번째 실행 후에도 건수가 100 (200이면 DELETE가 안 된 것)

## 7. 실패 처리

테이블 하나가 실패해도 `fail_log`에 기록하고 다음 테이블로 넘어가게 합니다. 실패할 수 있는 곳은 Loop 안의 두 노드입니다.

| 실패 지점 | 예 | 기록 노드 |
|---|---|---|
| 2번 Bash (테이블 정보) | DDL 없음, 메타 중복 | `ParamFail_logging` |
| 3번 Run DataStage job | 원천 조회 오류, 타입 변환 오류 | `ETL_Fail_logging` |

```
[2] 테이블 정보 ──(Completed)──→ [3] Run DataStage job ──(Failed)──→ [ETL_Fail_logging]
       │
       └──(Failed)──→ [ParamFail_logging]
```

### 7-1. 기록 노드 2개 (Loop 안, Run Bash script)

두 노드 모두 스크립트는 [`pipeline/3_fail_log.sh`](pipeline/3_fail_log.sh) (인증서만 바꾸기). 출력 변수는 없습니다.

환경 변수:

| 이름 | ParamFail_logging | ETL_Fail_logging |
|---|---|---|
| `PRESTO_URL`, `PRESTO_USER` | 1번과 같음 | 1번과 같음 |
| `PRESTO_PASSWORD` | 파이프라인 매개변수 `presto_password` | 파이프라인 매개변수 `presto_password` |
| `SRC_SYS_CD` | `eam` | `eam` |
| `TBL` | Loop → 항목(item) | Loop → 항목(item) |
| `BASE_DT` | 1번 Bash → `base_dt` | 1번 Bash → `base_dt` |
| `FAIL_STEP` | `table_info` (직접 입력) | `job` (직접 입력) |
| `ERR_MSG` | 2번 Bash → **Status message** | 3번 job → **Status message** |

- 노드 출력의 Status message는 실패 상태와 함께 남는 메시지라, 실패 이유가 `fail_log.err_msg`에 기록됩니다.
- `JOB_RUN_ID`는 넣지 않습니다. job 실행 ID는 job 로그에서 확인합니다.

### 7-2. 링크 조건

링크에 마우스를 올리고 **Add condition** → 조건 유형 **Condition Response** → 이전 노드 상태 선택 → 저장.

| 링크 | 선택할 상태 |
|---|---|
| 2번 → 3번 | **Completed** |
| 2번 → ParamFail_logging | **Failed** |
| 3번 → ETL_Fail_logging | **Failed**, **Completed with errors** |

저장하면 링크에 조건 아이콘이 표시됩니다. 조건이 없는 링크는 앞 노드의 결과와 상관없이 실행되니, 세 링크 모두 조건을 겁니다.

### 7-3. 노드 오류 정책

2번 Bash와 3번 job 노드를 각각 열어 **Override default error policy** 체크 → **Continue pipeline on error**.

- 이게 없으면 실패한 순간 파이프라인 전체가 멈추고, 기록 노드도 다음 테이블도 실행되지 않습니다.
- 기록 노드 2개는 기본값 그대로 둡니다. 기록 자체가 실패하면(예: Presto 연결 문제) 멈추는 게 맞습니다.

## 8. 실패 시험

DDL이 없는 가짜 테이블을 메타에 넣어 실패를 일부러 만듭니다.

```sql
INSERT INTO raw_struct.temp.temp_tbl_meta
VALUES ('eam', 'maximo', 'zz_fail_test', '1=1', 'Y');
```

실행 후:

- [ ] `zz_fail_test`에서 2번 노드 실패 → `ParamFail_logging` 실행
- [ ] 나머지 3개 테이블은 정상 적재
- [ ] `fail_log`에 한 행 (`fail_step` = `table_info`, `err_msg`에 실패 이유)

```sql
SELECT * FROM raw_struct.temp.fail_log ORDER BY fail_dtm DESC;
```

확인 후 정리:

```sql
DELETE FROM raw_struct.temp.temp_tbl_meta WHERE src_tbl = 'zz_fail_test';
DELETE FROM raw_struct.temp.fail_log WHERE tgt_tbl = 'zz_fail_test';
```

job 단계 실패(`ETL_Fail_logging`)도 시험하려면, 원천에 없는 컬럼이 Iceberg DDL에 있는 테이블처럼 job에서 오류가 나는 경우로 확인합니다. 마땅한 테이블이 없으면 실제 89개 실행 결과로 확인합니다.

## 9. 89개 전체 실행

메타를 전부 `'Y'`로 바꿉니다.

```sql
DELETE FROM raw_struct.temp.temp_tbl_meta WHERE src_sys_cd = 'eam';
```

```sql
INSERT INTO raw_struct.temp.temp_tbl_meta
SELECT 'eam', 'maximo', table_name, '1=1', 'Y'
FROM raw_struct.information_schema.tables
WHERE table_schema = 'eam' AND table_type = 'BASE TABLE';
```

- `'maximo'`는 실제 원천 스키마 이름
- Loop는 한 테이블씩 순서대로 돌기 때문에, job 하나가 1분이면 89개에 1시간 30분 정도 걸립니다.

결과 확인:

```sql
-- 실패한 테이블
SELECT tgt_tbl, fail_step, err_msg, fail_dtm
FROM raw_struct.temp.fail_log
WHERE base_dt = DATE '오늘날짜'
ORDER BY fail_dtm;
```

```sql
-- 테이블별 적재 건수
SELECT table_name
FROM raw_struct.information_schema.tables
WHERE table_schema = 'eam';
```

테이블별 건수는 `SELECT count(*) FROM raw_struct.eam.테이블명` 으로 확인하거나, 필요하면 한 번에 보는 쿼리를 따로 만듭니다.

`col_list가 2KB를 넘음` 경고가 나온 테이블은 2번 로그에서 확인해 따로 정리합니다.
