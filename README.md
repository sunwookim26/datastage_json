# DataStage ETL 설정 순서 (원천 DB → Iceberg)

원천 DB(MS SQL) 테이블을 Iceberg RAW 테이블로 적재하는 ETL flow 하나의 설정 순서입니다.
테이블 이름 등은 파라미터로 받아서, 나중에 파이프라인이 메타 테이블을 읽어 테이블마다 이 ETL을 호출합니다.

```
MS SQL Server  →  Transformer  →  IBM watsonx.data Presto
(원천 컬럼 읽기)   (관리 컬럼 4개 추가)   (Ingest로 적재)
```

| 순서 | 할 일 |
|---|---|
| 0 | 준비: 연결 asset, Iceberg 대상 테이블 DDL |
| 1 | 메타 테이블 만들기 |
| 2 | MS SQL Server 노드 |
| 3 | Transformer 노드 |
| 4 | Presto 노드 |
| 5 | flow 파라미터 등록 |
| 6 | 저장 → 컴파일 |

예시 값: 원천 시스템 `lims`, 원천 스키마 `master`, 원천 테이블 `country` → Iceberg `raw_struct.lims.country`

---

## 0. 준비

- 연결 asset 2개: 원천 MS SQL Server(읽기 전용 계정), IBM watsonx.data Presto
- Iceberg 대상 테이블이 DDL로 만들어져 있어야 함
  - 카탈로그 `raw_struct`, 스키마 = 원천 시스템 코드(소문자), 테이블 = 원천 테이블명(소문자)
  - **관리 컬럼 4개가 맨 앞**, 그 뒤에 원천 컬럼
  - 파티션 `base_dt`

```text
btch_id, base_dt, ld_dtm, src_sys_cd, 원천컬럼1, 원천컬럼2, ...
```

## 1. 메타 테이블

```sql
CREATE SCHEMA IF NOT EXISTS raw_struct.temp;
```

```sql
CREATE TABLE IF NOT EXISTS raw_struct.temp.temp_tbl_meta (
    src_sys_cd  varchar,   -- 원천 시스템 (예: lims) → Iceberg 스키마
    src_schema  varchar,   -- 원천 스키마 (예: master)
    src_tbl     varchar,   -- 원천 테이블 (예: country) → Iceberg 테이블
    where_cond  varchar,   -- 추출 조건 (전체면 1=1)
    use_yn      varchar    -- 실행 대상 여부 (Y/N)
) WITH (format = 'PARQUET');
```

```sql
INSERT INTO raw_struct.temp.temp_tbl_meta
VALUES ('lims', 'master', 'country', '1=1', 'Y');
```

조회 형태 (나중에 파이프라인이 사용):

```sql
SELECT src_sys_cd,
       src_schema || '.' || src_tbl AS src_table,
       lower(src_sys_cd)            AS tgt_schema,
       lower(src_tbl)               AS tgt_tbl,
       where_cond
FROM raw_struct.temp.temp_tbl_meta
WHERE use_yn = 'Y';
```

## 2. MS SQL Server 노드

| 항목 | 값 |
|---|---|
| 연결 | 원천 MS SQL Server 연결 asset |
| 읽기 방법 | 선택 명령문 (Select statement) |
| 그 밖의 항목 | 기본값 |

```sql
SELECT TOP 500 #col_list#
FROM #src_table#
WHERE #where_cond#
```

- 관리 컬럼은 넣지 않음 (Transformer에서 만듦)
- `SELECT *` 사용 안 함: Ingest는 컬럼을 **이름이 아니라 순서로** 넣기 때문에, 순서가 다르면 값이 밀려 들어감
- `TOP 500`은 운영 서버 보호용 시험 제한. `ORDER BY` 넣지 않음

**출력 링크 (MS SQL → Transformer)**: RCP 켜기, 컬럼 정의 안 함

## 3. Transformer 노드

**출력 링크 (Transformer → Presto)**: RCP 켜기, 아래 4개 컬럼을 **이 순서대로** 추가

| 순서 | 컬럼 | 타입 | derivation |
|---|---|---|---|
| 1 | `btch_id` | VarChar(64) | `DSJobRunId` |
| 2 | `base_dt` | Date | `StringToDate(base_dt, "%yyyy-%mm-%dd")` |
| 3 | `ld_dtm` | Timestamp (마이크로초) | `CurrentTimestampMS()` |
| 4 | `src_sys_cd` | VarChar | `src_sys_cd` |

- RCP에서는 직접 추가한 컬럼이 앞에 오고, 원천 컬럼이 뒤에 붙음 → DDL 순서와 일치
- 컬럼 이름·순서는 DDL과 똑같이 (소문자)
- `DSJobRunId`: 실행마다 새로 생기는 DataStage 실행 ID (내장 매크로)
- derivation에 파라미터를 넣을 때는 expression 편집기의 파라미터 목록에서 고르기

## 4. Presto 노드 (IBM watsonx.data Presto)

| 항목 | 값 |
|---|---|
| 연결 | watsonx.data Presto 연결 asset |
| 엔진 ID | 연결 asset과 같은 엔진 |
| 카탈로그 | `raw_struct` |
| 스키마 | `#tgt_schema#` |
| 테이블 | `#tgt_tbl#` |
| 테이블 조치 | Append (Ingest가 보이려면 Append) |
| 쓰기 모드 | Ingest |
| 파티션 컬럼 | `base_dt` (비우면 base_dt가 NULL) |
| 그 밖의 항목 | 기본값 |

**이전 SQL** (같은 날짜 재실행 시 중복 방지. "이전 SQL (노드)" 아님)

```sql
DELETE FROM raw_struct.#tgt_schema#.#tgt_tbl#
WHERE base_dt = DATE '#base_dt#'
```

**입력 링크 (Transformer → Presto)**: RCP 켜기, 컬럼 정의 안 함

## 5. flow 파라미터

`{#}` → 추가 → 로컬 매개변수. 모두 **String**

| 이름 | 쓰는 곳 | 값 예시 |
|---|---|---|
| `col_list` | MS SQL SELECT | `[COL1], [COL2]` (원천 컬럼만, Iceberg 순서) |
| `src_table` | MS SQL FROM | `master.country` |
| `where_cond` | MS SQL WHERE | `1=1` (기본값으로 넣어 둠) |
| `base_dt` | Transformer, Presto 이전 SQL | `2026-12-18` |
| `src_sys_cd` | Transformer | `lims` |
| `tgt_schema` | Presto 스키마 | `lims` |
| `tgt_tbl` | Presto 테이블 | `country` |

`col_list` 값 만들기 (DBeaver):

```sql
SELECT array_join(array_agg('[' || column_name || ']' ORDER BY ordinal_position), ', ')
FROM raw_struct.information_schema.columns
WHERE table_schema = 'lims'
  AND table_name = 'country'
  AND column_name NOT IN ('btch_id', 'base_dt', 'ld_dtm', 'src_sys_cd');
```

## 6. 저장 → 컴파일

컴파일 후 ETL만 단독으로 시험하려면 파라미터 기본값에 테이블 하나의 값을 넣고 job을 실행합니다.

```sql
SELECT btch_id, base_dt, ld_dtm, src_sys_cd, count(*)
FROM raw_struct.lims.country
GROUP BY 1, 2, 3, 4;
```

- [ ] 500건 이하로 적재
- [ ] 관리 컬럼 4개가 채워짐
- [ ] 원천과 몇 행 비교해 값이 제자리에 있음

---

## 확인 필요

| 항목 | 내용 |
|---|---|
| 컴파일 | 노드 2개짜리 flow도 메시지 없이 실패 → DataStage 환경 문제로 보고 다른 프로젝트에서 재확인 예정 |
| 파라미터 이름 | `base_dt`, `src_sys_cd`가 출력 컬럼 이름과 같음. 컴파일 오류가 나면 `p_base_dt`, `p_src_sys_cd`로 바꿔 시험 |
| `ld_dtm` 시간대 | 런타임이 한국 시간과 14시간 차이(미국 동부). 한국 시간이 필요하면 파이프라인에서 `date -u -d '+9 hours' '+%Y-%m-%d %H:%M:%S'`로 만든 값을 파라미터로 받아 `StringToTimestamp`로 변환 |
| 다음 단계 | 파이프라인: 메타 읽기(Bash) → Loop → Run DataStage job |

---

# EAM (Maximo, IBM Db2) ETL

위 MS SQL ETL과 구조는 같고 원천 노드만 다릅니다. 시험 시 테이블 1개(100행) 적재 확인 완료 (2026-12-21).

| 노드 | 설정 |
|---|---|
| **IBM Db2 for DataStage** | 출력 탭: SQL 생성 해제, 따옴표로 묶인 ID 사용 해제, 파티션된 읽기 해제, 나머지 기본값 |
| Transformer | 출력 링크 RCP, 컬럼 4개 (`src_sys_cd` derivation = 파라미터 `src_sys_cd`) |
| watsonx.data Presto | 카탈로그 `raw_struct`, 스키마 `#tgt_schema#`, 테이블 `#tgt_tbl#`, Append, Ingest, 파티션 `base_dt` |

Db2 선택 명령문 (컬럼은 대괄호 없이, 소문자여도 Db2가 대문자로 찾음):

```sql
SELECT #col_list#
FROM #src_table#
WHERE #where_cond#
FETCH FIRST 100 ROWS ONLY
WITH UR
```

flow 파라미터 (모두 String, 기본값 없음): `col_list`, `src_table`, `where_cond`, `tgt_schema`, `tgt_tbl`, `src_sys_cd`

메타 테이블에 EAM 테이블 넣기 (Iceberg `raw_struct.eam`에 DDL이 있는 테이블 전부):

```sql
INSERT INTO raw_struct.temp.temp_tbl_meta
SELECT 'eam', 'maximo', table_name, '1=1', 'Y'
FROM raw_struct.information_schema.tables
WHERE table_schema = 'eam' AND table_type = 'BASE TABLE';
```

# 파이프라인

```
[1] Bash: 대상 테이블 목록  →  [Loop]  →  [2] Bash: 테이블 정보  →  [3] Run DataStage job
```

| 노드 | 스크립트 | 환경 변수 | 출력 변수 |
|---|---|---|---|
| 1. Run Bash script (Loop 밖) | [`pipeline/1_meta_list.sh`](pipeline/1_meta_list.sh) | `PRESTO_URL`, `PRESTO_USER`, `PRESTO_PASSWORD`, `SRC_SYS_CD` | `target_list` (List), `base_dt` |
| Loop in sequence | - | 목록: 1번 노드의 `target_list` | (item) |
| 2. Run Bash script (Loop 안) | [`pipeline/2_table_info.sh`](pipeline/2_table_info.sh) | 1번과 같음 + `TBL` = Loop의 item, `COL_QUOTE` (MS SQL이면 `bracket`, Db2면 비움) | `src_table`, `tgt_schema`, `tgt_tbl`, `where_cond`, `col_list`, `ld_dtm` |
| 3. Run DataStage job (Loop 안) | - | job 파라미터 6개 ← 2번 노드 출력 5개 + `src_sys_cd` | - |

- Loop 목록에는 **테이블 이름만** 담습니다. 컬럼 목록까지 담으면 89개 테이블 목록이 변수 크기 제한(2KB)을 넘기 때문입니다. 컬럼 목록은 Loop 안에서 테이블마다 따로 읽습니다.
- 두 스크립트 모두 맨 위 인증서만 연결 asset과 같은 내용으로 바꿉니다.
- `PRESTO_USER` = `ibmlhapikey_로그인아이디`, `PRESTO_PASSWORD` = 암호화 파이프라인 매개변수(API 키)
- 2번 로그에 `col_list가 2KB를 넘음`이 나오는 테이블은 컬럼이 많은 테이블입니다. 실패하면 그 테이블만 따로 처리 방법을 정합니다.

남은 작업(한국 시각, 같은 날짜 DELETE, 실패 기록, 89개 실행)은 **[eam_temp_process.md](eam_temp_process.md)** 순서대로 진행합니다. 실패 기록 스크립트: [`pipeline/3_fail_log.sh`](pipeline/3_fail_log.sh)

# 파이프라인: 시스템별 동시 실행 (LIMS1, LIMS2, 이후 EAM 등)

메타 테이블을 **한 번** 읽어 시스템별 목록으로 나누고, 시스템마다 Loop 줄을 나란히 둡니다. 시스템끼리는 동시에, 시스템 안에서는 테이블을 순서대로 처리합니다.

```
                ┌→ lims1_list → [Loop] → [Parameters_lims1] ─(완료됨)→ [LIMS1_DataStage]
[MetaTable] ────┤
                └→ lims2_list → [Loop] → [Parameters_lims2] ─(완료됨)→ [LIMS2_DataStage]
```

| 노드 | 스크립트 / 설정 |
|---|---|
| **MetaTable** (1개) | [`pipeline/1_meta_split.sh`](pipeline/1_meta_split.sh). 환경 변수 `PRESTO_URL`, `PRESTO_USER`, `PRESTO_PASSWORD`, `SRC_SYS_CD`(선택), `BASE_DT`(선택). 출력 변수 `base_dt`(String) + 시스템마다 `<시스템>_list`(List) |
| Loop (시스템마다) | 목록 입력: MetaTable → `<시스템>_list` |
| Parameters (시스템마다) | [`pipeline/2_table_info.sh`](pipeline/2_table_info.sh). `SRC_SYS_CD` = 그 시스템, `TBL` = Loop 항목, MS SQL이면 `COL_QUOTE` = `bracket` |
| DataStage job (시스템마다) | 그 시스템의 job. `p_base_dt` ← MetaTable → `base_dt`, 나머지 ← Parameters 출력, `src_sys_cd` = 그 시스템 |

**MetaTable 실행 방법**

| `SRC_SYS_CD` | 동작 |
|---|---|
| 비움 | 메타의 `use_yn='Y'` 전체를 읽어 시스템별 목록을 채움 |
| `lims1` | lims1 목록만 채우고 나머지 목록은 빈 목록 → 그 Loop들은 돌지 않음 |
| `lims1,lims2` | 두 시스템만 |

- 파이프라인 매개변수(예: `run_sys`, `run_base_dt`)를 만들어 `SRC_SYS_CD`, `BASE_DT`에 연결해 두면, 실행할 때마다 시스템과 기준일을 고를 수 있습니다. 둘 다 비우면 전체 시스템, 오늘 한국 날짜.
- **시스템 추가:** MetaTable에 출력 변수 `<시스템>_list` 하나 추가 → Loop 줄 하나 복사 후 값 변경. 스크립트는 고치지 않습니다.
- 메타에 있는데 출력 변수가 없는 시스템은 로그에 `이번 실행에서 빠진 시스템`으로 표시됩니다.
- 빈 목록이 들어간 Loop가 오류 없이 넘어가는지는 실제 환경에서 처음 한 번 확인이 필요합니다.

# EQUIS (Veeva Vault)

객체 1개를 ETL 하나에서 수집하는 구조(설계안): **[equis_veeva_etl.md](equis_veeva_etl.md)**
