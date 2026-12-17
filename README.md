# DataStage 개발 가이드

원천 DB → Iceberg RAW 적재를 개발하면서 **지금 무엇을 먼저 할지, 화면에서 무엇을 설정할지** 정리하는 문서입니다.
막히거나 새로 확인된 내용이 생기면 계속 업데이트합니다.

> ⚠️ public 저장소입니다. 접속 정보, 계정, 고객사명, 실제 테이블 목록·데이터는 적지 않습니다. 예시 이름은 모두 설명용입니다.

마지막 업데이트: 2026-12-17

---

## 지금 할 일

> **현재 목표: LIMS2 소량 테이블로 고객 데모** → **[DEMO.md](DEMO.md)** 를 순서대로 따라 하세요. (원천 연결 ✅, watsonx.data 연결 ✅, 다음은 테이블 고르기와 DDL 실행)
>
> watsonx.data 연결 만드는 법: **[연결asset.md](연결asset.md)**
>
> 원천 컬럼이 바뀔 때의 설계: **[설계_스키마변경.md](설계_스키마변경.md)**
>
> 운영 구조(여러 시스템, 메타 RDB 이전 후) 기본안: **[설계_운영구조.md](설계_운영구조.md)**
>
> 파이프라인 노드 3개 설정: **[job설정.md](job설정.md)** ← 지금 여기. ETL Flow는 설정만 마쳤고 실행 확인 전
>
> 아래 STEP은 단계별 설정을 자세히 볼 때 참고합니다.

**STEP 1부터 순서대로.** 앞 단계가 되기 전에는 다음으로 넘어가지 않습니다.

| 순서 | 할 일 | 끝났다고 보는 기준 | 상태 |
|---|---|---|---|
| **STEP 1** | [DDL 만들고 테스트 테이블 1개 생성](#step-1-ddl-만들고-테이블-생성) | Presto에서 빈 테이블 조회됨 | ⬜ |
| STEP 2 | [Flow 1개 만들기](#step-2-flow-만들기) | 컴파일 성공 | ⬜ |
| STEP 3 | [첫 적재와 확인](#step-3-첫-적재와-확인) | 원천과 건수 일치, 컬럼 값이 비어 있지 않음 | ⬜ |
| STEP 4 | [재실행 테스트](#step-4-재실행-테스트) | 같은 날짜로 두 번 돌려도 건수 그대로 | ⬜ |
| STEP 5 | [증분 조건 넣기](#step-5-증분-조건-넣기) | 구간 안의 행만 적재됨 | ⬜ |
| STEP 6 | [까다로운 테이블로 확인](#step-6-까다로운-테이블로-확인) | 대용량·한글·컬럼 많은 테이블 통과 | ⬜ |

**보류 중:** SAP(RFC) 연결 정보 대기, Veeva는 별도 흐름이라 STEP 3 이후 시작

---

## 정해진 것

| 항목 | 내용 |
|---|---|
| 구조 | 원천 커넥터 → Transformer → watsonx.data 커넥터. 중간 Data Set은 만들지 않음 |
| 타겟 이름 | `raw_iceberg.{시스템 코드 소문자}.{테이블명 소문자}` (정식). **지금은 임시로 `iceberg.lims_test_schema.{테이블명 소문자}`** |
| 적재 방식 | 증분이 기본. 수정일시 컬럼이 없는 테이블은 예외로 따로 결정 |
| 쓰기 방식 | Ingest + Append |
| 관리 컬럼 | `btch_id`, `base_dt`(파티션), `ld_dtm`, `src_sys_cd` |
| 재실행 | 같은 `base_dt`를 지우고 다시 추가 |
| 내 담당이 아닌 것 | 메타 테이블, 공통 파이프라인, Job 파라미터 규칙, BRONZE 설계 |
| 내 Flow에서 지킬 것 | 메타 테이블을 직접 조회하지 않고 값은 파라미터로만 받기 (나중에 메타가 RDB로 옮겨가도 Flow는 그대로) |

---

## STEP 1. DDL 만들고 테이블 생성

1. `type_converting` 저장소를 ZIP으로 다시 받아 시스템에 맞는 `DDL_*.py`를 Langflow Code 창에 통째로 붙여 넣기
2. DDL 생성 → 끝부분에 파티션이 있는지 확인

   ```sql
   WITH (
       format = 'PARQUET',
       partitioning = ARRAY['base_dt']
   );
   ```

3. 예전에 만든 DDL은 다시 뽑기. 직접 고칠 때는 `format` 줄 끝에 쉼표를 붙이고 `partitioning` 줄 추가
4. 테스트 테이블 고르기: **접속되는 MS SQL 원천, 몇천 건 이하, 일반 타입(문자·숫자·날짜)만 있는 것**
5. Presto에서 그 테이블 DDL만 실행하고 확인

   ```sql
   SHOW CREATE TABLE iceberg.lims_test_schema.tb_result;
   ```

> `CREATE TABLE IF NOT EXISTS`는 이미 있는 테이블을 바꾸지 않습니다. 파티션 없이 만든 테이블은 데이터가 없을 때 지우고 다시 만드세요.

## STEP 2. Flow 만들기

```
[MS SQL 커넥터] ──▶ [Transformer] ──▶ [IBM watsonx.data Presto 커넥터]
```

첫 Flow는 파라미터 없이 **값을 직접 입력**해서 만듭니다.

### 2-1. 원천 커넥터

- 읽기 방식: SQL 문(Select statement)
- `SELECT *`는 쓰지 않고 컬럼을 모두 나열. 이름은 RAW 테이블과 같게 **소문자 별칭**

```sql
SELECT RESULT_ID AS result_id,
       RESULT_NM AS result_nm,
       UPD_DT    AS upd_dt
FROM dbo.TB_RESULT
```

Oracle은 별칭에 큰따옴표가 필요합니다: `RESULT_ID AS "result_id"`

### 2-2. Transformer

원천 컬럼은 건드리지 않고 관리 컬럼 4개만 추가합니다.

| 컬럼 | 타입 | 첫 테스트 값 |
|---|---|---|
| `btch_id` | VarChar | `"TEST001"` |
| `base_dt` | Date | `StringToDate("2026-12-17", "%yyyy-%mm-%dd")` |
| `ld_dtm` | Timestamp | `CurrentTimestamp()` |
| `src_sys_cd` | VarChar | `"LIMS"` (공통 담당자에게 코드값 확인) |

### 2-3. 타겟 커넥터

**IBM watsonx.data Presto**를 씁니다. 이름이 그냥 "Presto"인 커넥터가 아닙니다.

| 메뉴 | 설정 | 설명 |
|---|---|---|
| **테이블 조치** (Table action) | **Append (추가)** | 먼저 바꿔야 쓰기 모드가 나타남 |
| **쓰기 모드** (Write mode) | **Ingest (수집)** | Presto를 거치지 않고 스토리지에 바로 씀 |
| 카탈로그 / 스키마 / 테이블 | `iceberg` / `lims_test_schema` / `tb_result` | 오타 주의. Append는 없는 테이블을 새로 만듦 |
| 엔진 ID | Presto(Java) 엔진 ID | 이전 SQL 실행에 필요할 수 있음 |
| **파티션 컬럼** | **`base_dt`** | DDL에 파티션이 있어도 비워두면 `base_dt`가 NULL로 들어감 |
| 이전 SQL | 비워두기 | STEP 4에서 추가 |
| 이후 SQL | 비워두기 | |
| 힙 크기 | 기본값 (512MB) | 메모리 오류가 나면 늘리기 |
| 부분 크기 | 기본값 (20MB) | 파일을 나눠 올리는 단위 |
| Execution mode / Combinability mode | 기본값 | |

> 테이블 조치에서 **Create, Replace, Truncate는 쓰지 않습니다.** Replace와 Truncate는 그동안 쌓은 데이터를 지웁니다.

### 2-4. RCP 켜기

RCP(Runtime column propagation)는 컬럼을 하나하나 정의하지 않아도 끝까지 넘겨주는 기능입니다.

1. 프로젝트 설정에서 RCP 사용 허용
2. 원천 커넥터와 Transformer **각각** Output → Columns 탭에서 RCP 체크

하나라도 꺼지면 **오류 없이 컬럼이 빠집니다.**

## STEP 3. 첫 적재와 확인

컴파일 → 실행 후 Presto에서 확인합니다.

```sql
-- 건수: 원천의 SELECT count(*) 와 비교
SELECT base_dt, count(*) FROM iceberg.lims_test_schema.tb_result GROUP BY base_dt;

-- 값이 비어 있는 컬럼이 없는지, 한글과 날짜가 맞는지
SELECT * FROM iceberg.lims_test_schema.tb_result LIMIT 20;

-- base_dt 파티션이 생겼는지
SELECT * FROM iceberg.lims_test_schema."tb_result$partitions";
```

| 증상 | 먼저 볼 곳 |
|---|---|
| 관리 컬럼만 있고 원천 컬럼이 비어 있음 | RCP, 컬럼 별칭의 대소문자 |
| 관리 컬럼이 비어 있음 | Transformer 식 |
| 타입 오류로 Job 실패 | 해당 컬럼을 원천 SQL에서 CAST |
| 조회했는데 0건 | 타겟 테이블명 오타로 다른 테이블이 생겼는지 |
| `ld_dtm`이 9시간 차이 | 실행 환경이 UTC. 한국 시간으로 맞추는 방법을 공통 담당자와 확인 |

## STEP 4. 재실행 테스트

타겟 커넥터의 **이전 SQL**에 추가하고 같은 날짜로 두 번 실행합니다.

```sql
DELETE FROM iceberg.lims_test_schema.tb_result WHERE base_dt = DATE '2026-12-17'
```

- 건수가 그대로면 성공
- 두 배가 되면 이전 SQL이 실행되지 않은 것. 엔진 ID를 확인하고, 그래도 안 되면 삭제를 별도 Job으로 분리하는 방안을 공유

## STEP 5. 증분 조건 넣기

원천 SQL에 구간 조건을 붙입니다. 시작은 포함, 끝은 제외입니다.

```sql
WHERE UPD_DT >= '2026-12-16 00:00:00'
  AND UPD_DT <  '2026-12-17 00:00:00'
```

이때부터 직접 입력한 값을 파라미터로 바꿉니다. **파라미터 이름은 공통 담당자에게 받은 것을 그대로** 씁니다.

테이블별로 미리 확인할 것:

- [ ] 수정일시 컬럼이 있는가 (등록일시만 있으면 증분 불가)
- [ ] 신규 등록 때도 수정일시가 채워지는가
- [ ] 원천에서 행을 삭제하는가 (증분으로는 삭제를 못 잡음)
- [ ] 첫 전체 적재를 나눠서 해야 할 만큼 큰가

## STEP 6. 까다로운 테이블로 확인

- [ ] 1천만 건 이상
- [ ] 한글, 긴 문자열(`nvarchar(max)`, CLOB)
- [ ] `datetime2(7)`, `uniqueidentifier`, `money`, 자릿수 없는 `NUMBER`
- [ ] 컬럼이 70개 이상 (파라미터는 이름을 포함해 2KB까지라 컬럼 목록이 잘릴 수 있음)

자주 쓰는 CAST (MS SQL):

```sql
CAST(upd_dt AS datetime2(6)) AS upd_dt
CAST(guid   AS varchar(36))  AS guid
CAST(amt    AS decimal(19,4)) AS amt
```

---

## 확인이 필요한 것

| 내용 | 누구에게 | 상태 |
|---|---|---|
| 공통 범용 Flow를 누가 만드는지, Job 파라미터 이름 | 공통 담당자 | ⬜ |
| 테이블별 수정일시 컬럼·PK·증분 가능 여부를 누가 정리하는지 | 설계 담당 | ⬜ |
| 수정일시 컬럼이 없는 테이블 처리 방법 | 설계 담당 | ⬜ |
| 파라미터 2KB 제한을 늘릴 수 있는지 | 설치 담당자 | ⬜ |
| SAP 커넥터 라이선스, NW RFC SDK 반입, RFC 계정 | SAP·설치 담당자 | 정보 대기 |
| 구버전 원천 DB(Oracle, MS SQL) 접속 가능 여부 | 직접 접속 테스트 | ⬜ |

## 질문과 답

**Data Set은 준비 안 해도 되나?**
네. 커넥터가 Iceberg에 바로 씁니다. Data Set은 DataStage 안에서만 쓰는 임시 파일입니다.

**쓰기 모드(Write mode)가 안 보인다**
테이블 조치가 Create면 숨겨집니다. Append로 바꾸면 나타납니다. (IBM SDK 정의로 확인, 실제 화면 확인 전)

**메타 테이블과 워터마크의 차이는?**
메타 테이블은 무엇을 어떻게 수집할지 적은 목록이고, 워터마크는 다음 증분의 시작점입니다. 워터마크는 실행 기록의 마지막 성공 지점에서 계산합니다.

**ERP DDL을 SAP 타입으로 바꿔야 하나?**
지금은 그대로 둡니다. 결과가 거의 같고, 정수형 정도만 RFC 연결 후 대조하면 됩니다.

## 변경 이력

| 날짜 | 내용 |
|---|---|
| 2026-12-18 | [설계_운영구조.md](설계_운영구조.md) 추가 (준비 job + 실행 계획 테이블 + 적재 파이프라인) |
| 2026-12-18 | [설계_스키마변경.md](설계_스키마변경.md) 추가, job설정.md 10번을 Iceberg 순서 조립 방식으로 교체 |
| 2026-12-17 | 파이프라인 설정 가이드 [job설정.md](job설정.md) 추가 |
| 2026-12-17 | watsonx.data 연결 성공, [연결asset.md](연결asset.md) 추가 |
| 2026-12-17 | 첫 데모 가이드 [DEMO.md](DEMO.md) 추가, LIMS2 원천 연결 확인 |
| 2026-12-17 | 저장소를 README 하나로 정리. 이전 샘플 JSON·스크립트는 커밋 `ac03f07`에서 볼 수 있음 |
