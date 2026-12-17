# 첫 데모: LIMS2 소량 테이블 적재

작은 테이블 2~3개를 Iceberg RAW에 적재하고, **날짜를 바꿔 실행할 때마다 `base_dt` 파티션이 하나씩 쌓이는 모습**을 보여주는 것이 목표입니다.

> 테이블·컬럼 이름은 모두 예시입니다. 실제 이름, 접속 정보, 데이터는 이 public 저장소에 적지 않습니다.
> 메타 조회 스크립트는 가짜 Presto 서버로만 테스트했고, 실제 DataStage 환경에서는 아직 확인 전입니다.

## 만들 것

| 종류 | 이름(예시) | 하는 일 |
|---|---|---|
| **파이프라인** 1개 | `PL_DEMO_RAW` | 메타 테이블을 읽고 테이블 수만큼 ETL 호출. **실행은 이것만** |
| **DataStage Flow** 1개 | `FL_RAW_MSSQL` | 받은 값으로 테이블 1개 적재 |

```
파이프라인 PL_DEMO_RAW   (입력: 시스템, 기준일, 수집 구간)
┌──────────────────────────────────────────────────────┐
│ [Run Bash script]  메타 테이블(Iceberg) 조회          │
│        │  대상 목록                                   │
│        ▼                                              │
│ [Loop in sequence]  테이블 1개씩                      │
│    └─ [Run DataStage job]  값을 파라미터로 전달       │
└──────────────┬───────────────────────────────────────┘
               ▼
DataStage Flow FL_RAW_MSSQL
[Microsoft SQL Server] ─▶ [Transformer] ─▶ [IBM watsonx.data Presto]
  구간만 SELECT            관리 컬럼 4개     Ingest + Append
```

## 진행 순서

| 순서 | 할 일 | 끝났다고 보는 기준 | 상태 |
|---|---|---|---|
| 0 | LIMS2 원천 연결 | 연결 테스트 성공 | ✅ |
| 0 | [watsonx.data 연결](연결asset.md) | 연결 테스트 성공 | ✅ |
| 1 | [테이블 고르기](#1-테이블-고르기) | 2~3개 확정, 고객 동의 | ⬜ |
| 2 | [DDL 실행](#2-ddl-실행) | 빈 테이블 조회됨 | ⬜ |
| 3 | [Flow 만들기](#3-flow-만들기) | 컴파일 성공 | ⬜ |
| 4 | [Flow만 직접 실행](#4-flow만-직접-실행) | 첫 적재 건수 일치 | ⬜ |
| 5 | [날짜별로 쌓기](#5-날짜별로-쌓기) | 파티션 3개, 합계가 원천과 일치 | ⬜ |
| 6 | [메타 테이블과 파이프라인](#6-메타-테이블과-파이프라인) | 파이프라인 한 번으로 전체 테이블 적재 | ⬜ |
| 7 | [고객에게 보여주기](#7-고객에게-보여주기) | | ⬜ |

**5번까지만 돼도 데모가 됩니다.** 6번이 막히면 Job을 직접 실행해서 보여주면 됩니다.

---

## 1. 테이블 고르기

- [ ] 수만 건 이하, 컬럼 30개 이하
- [ ] 일반 타입만 (문자, 숫자, 날짜). 이미지, XML, 긴 텍스트 제외
- [ ] **수정일시 컬럼이 있는 테이블 1~2개** + 없는 코드 테이블 1개
- [ ] 개인정보 없음. 보여줄 테이블과 화면을 **고객과 미리 합의**

데이터가 더 늘지 않는 테이블이면, 이미 있는 데이터를 **수정일시 기준으로 나눠서** 며칠에 걸쳐 들어온 것처럼 쌓습니다. 먼저 어느 날짜에 데이터가 있는지 원천에서 봅니다. 테이블 전체를 읽는 조회라 **원천이 운영 서버면 작은 테이블에만** 실행합니다.

```sql
SELECT CAST(UPD_DT AS date) AS d, COUNT(*) AS cnt
FROM dbo.TB_RESULT
GROUP BY CAST(UPD_DT AS date)
ORDER BY d DESC
```

데이터가 있는 **연속된 날짜 3개**를 고릅니다. 아래 예시는 12/15, 12/16, 12/17입니다. `d`가 NULL인 행은 증분 조건에 안 걸려 빠지므로 건수를 적어둡니다.

## 2. DDL 실행

1. `type_converting`으로 LIMS 2.0 DDL 생성
2. 고른 테이블의 DDL에서 앞부분 `raw_iceberg.lims2.`를 임시 위치인 `iceberg.lims_test_schema.`로 바꾸고 Presto에서 실행
3. 끝에 `partitioning = ARRAY['base_dt']`가 있는지 확인

```sql
SHOW CREATE TABLE iceberg.lims_test_schema.tb_result;
```

## 3. Flow 만들기

### 로컬 파라미터 (모두 String)

| 이름 | 예시 값 |
|---|---|
| `src_tbl` | `dbo.TB_RESULT` |
| `src_cols` | `RESULT_ID AS result_id, RESULT_NM AS result_nm, UPD_DT AS upd_dt` |
| `where_cond` | `UPD_DT < '20261216'` |
| `tgt_schema` | `lims_test_schema` |
| `tgt_tbl` | `tb_result` |
| `base_dt` | `2026-12-15` |
| `btch_id` | `DEMO_01` |
| `src_sys_cd` | `LIMS2` (정식 코드값은 공통 담당자에게 확인) |

데모용 이름입니다. 공통 파이프라인에 붙일 때 정해진 이름으로 바꿉니다.

### ① Microsoft SQL Server

읽기 방식을 **Select statement**로 바꾸고 입력합니다.

```sql
SELECT #src_cols# FROM #src_tbl# WHERE #where_cond#
```

`src_cols`에는 테이블의 **모든 컬럼**을 소문자 별칭과 함께 적습니다. 이름이 RAW 테이블 컬럼과 같아야 합니다.

### ② Transformer

출력 컬럼 4개만 추가합니다. 식에 들어가는 파라미터는 식 편집기에서 골라 넣습니다.

| 컬럼 | 타입 | 식 |
|---|---|---|
| `btch_id` | VarChar | `btch_id` 파라미터 |
| `base_dt` | Date | `StringToDate(base_dt 파라미터, "%yyyy-%mm-%dd")` |
| `ld_dtm` | Timestamp | `CurrentTimestamp()` |
| `src_sys_cd` | VarChar | `src_sys_cd` 파라미터 |

### ③ IBM watsonx.data Presto

| 메뉴 | 값 |
|---|---|
| 테이블 조치 | **Append(추가)** 먼저 선택 |
| 쓰기 모드 | **Ingest** |
| 카탈로그 / 스키마 / 테이블 | `iceberg` / `#tgt_schema#` / `#tgt_tbl#` |
| 이전 SQL | 처음에는 비움. 5번에서 추가 |
| **파티션 컬럼** | **`base_dt`** (비워두면 NULL로 들어감) |
| 나머지 | 기본값 |

### ④ RCP

SQL Server와 Transformer 각각 **출력 → 컬럼**에서 RCP를 켭니다. 꺼져 있으면 오류 없이 컬럼이 빠집니다.

저장 → 컴파일 → **Job 만들기**까지 합니다.

## 4. Flow만 직접 실행

파이프라인 없이 Job을 실행하면서 위 표의 값을 직접 넣습니다. 첫 실행은 **첫 기준일까지의 과거 데이터 전체**입니다.

```sql
-- 원천
SELECT COUNT(*) FROM dbo.TB_RESULT WHERE UPD_DT < '20261216';
-- Presto
SELECT COUNT(*) FROM iceberg.lims_test_schema.tb_result WHERE base_dt = DATE '2026-12-15';
SELECT * FROM iceberg.lims_test_schema.tb_result LIMIT 20;
```

건수가 같고, 빈 컬럼이 없고, 한글과 날짜가 맞으면 통과입니다.

## 5. 날짜별로 쌓기

파라미터만 바꿔 두 번 더 실행합니다. 시작은 포함, 끝은 제외입니다.

| 실행 | `base_dt` | `where_cond` |
|---|---|---|
| 1회차 (완료) | `2026-12-15` | `UPD_DT < '20261216'` |
| 2회차 | `2026-12-16` | `UPD_DT >= '20261216' AND UPD_DT < '20261217'` |
| 3회차 | `2026-12-17` | `UPD_DT >= '20261217' AND UPD_DT < '20261218'` |

```sql
SELECT base_dt, btch_id, COUNT(*) AS cnt, MAX(ld_dtm) AS ld_dtm
FROM iceberg.lims_test_schema.tb_result
GROUP BY base_dt, btch_id
ORDER BY base_dt;
```

- 날짜마다 한 줄씩 늘어나면 성공
- 세 건수의 합 = 원천의 `UPD_DT < '20261218'` 건수. 테스트 도중 원천이 수정되면 달라질 수 있음

### 수정일시가 없는 테이블

`where_cond`에 `1=1`을 넣습니다. 매번 **전체가 새 파티션으로 들어가므로** 날짜별 건수가 비슷하게 나오는 것이 정상입니다. 최신 데이터는 가장 큰 `base_dt` 하나만 봅니다.

### 같은 날짜를 다시 실행해도 중복되지 않게

이전 SQL에 추가하고 3회차를 한 번 더 실행합니다. 건수가 그대로면 통과입니다.

```sql
DELETE FROM iceberg.#tgt_schema#.#tgt_tbl# WHERE base_dt = DATE '#base_dt#'
```

건수가 두 배가 되면 이전 SQL이 동작하지 않은 것입니다. 데모에서는 Presto에서 같은 DELETE를 직접 실행한 뒤 다시 적재합니다.

## 6. 메타 테이블과 파이프라인

> **이 절은 [job설정.md](job설정.md)로 대체되었습니다.** Bash 노드에 `python3`가 없어 아래 스크립트는 쓸 수 없고, 메타 테이블 구조와 ETL 파라미터도 job설정.md 쪽이 최신입니다.

### 6-1. 데모용 메타 테이블

정식 메타 테이블이 생기기 전까지 쓰는 **임시 테이블**입니다. 스키마는 쓰기 권한이 있는 곳으로 바꿉니다.

```sql
CREATE TABLE IF NOT EXISTS iceberg.lims_test_schema.etl_tbl_meta (
    src_sys_cd varchar,
    src_tbl    varchar,
    src_cols   varchar,
    incr_col   varchar,   -- 없으면 NULL → 전체 적재
    tgt_schema varchar,
    tgt_tbl    varchar,
    exec_ord   integer,
    use_yn     varchar
) WITH (format = 'PARQUET');

INSERT INTO iceberg.lims_test_schema.etl_tbl_meta VALUES
('LIMS2', 'dbo.TB_RESULT', 'RESULT_ID AS result_id, RESULT_NM AS result_nm, UPD_DT AS upd_dt',
 'UPD_DT', 'lims_test_schema', 'tb_result', 1, 'Y'),
('LIMS2', 'dbo.TB_CODE', 'CODE AS code, CODE_NM AS code_nm',
 NULL, 'lims_test_schema', 'tb_code', 2, 'Y');
```

`src_cols`는 2KB를 넘지 않게 합니다. 컬럼 30개 이하면 보통 문제없습니다.

### 6-2. 파이프라인 파라미터

| 이름 | 예시 | 설명 |
|---|---|---|
| `src_sys_cd` | `LIMS2` | 수집할 시스템 |
| `base_dt` | `2026-12-17` | 파티션 날짜 |
| `from_dt` | `2026-12-17` | 구간 시작(포함). 첫 적재는 `1900-01-01` |
| `to_dt` | `2026-12-18` | 구간 끝(제외) |
| `btch_id` | `DEMO_03` | 실행마다 다르게 |

### 6-3. 노드 ① Run Bash script

먼저 노드에 쓸 도구가 있는지 확인합니다.

```bash
command -v python3 && python3 --version
```

**환경 변수**

| 이름 | 값 |
|---|---|
| `PRESTO_URL` | `https://<Presto 호스트>:<포트>` |
| `PRESTO_USER` | 계정 |
| `PRESTO_PASSWORD` | 암호화 파라미터로 연결 |
| `META_TABLE` | `iceberg.lims_test_schema.etl_tbl_meta` |
| `SRC_SYS_CD` / `FROM_DT` / `TO_DT` | 파이프라인 파라미터 `src_sys_cd` / `from_dt` / `to_dt` |

**출력 변수:** `target_list` (리스트 타입)

**스크립트**

```bash
python3 - <<'PY'
import base64, json, os, ssl, urllib.request
from datetime import date

def env(name, default=""):
    v = os.environ.get(name, default)
    if v and os.path.isfile(v):          # 암호화 파라미터는 값이 아니라 파일 경로로 들어옴
        with open(v) as f:
            v = f.read().strip()
    return v

def presto(sql):
    user, pw = env("PRESTO_USER"), env("PRESTO_PASSWORD")
    head = {"X-Presto-User": user, "Content-Type": "text/plain"}
    if pw:
        head["Authorization"] = "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()
    ctx = ssl.create_default_context(cafile=os.environ.get("PRESTO_CA_FILE") or None)
    url, body, rows = env("PRESTO_URL").rstrip("/") + "/v1/statement", sql.encode(), []
    while url:
        req = urllib.request.Request(url, data=body, headers=head)
        with urllib.request.urlopen(req, timeout=60, context=ctx) as r:
            res = json.load(r)
        if res.get("error"):
            raise SystemExit("Presto 오류: " + res["error"].get("message", ""))
        rows += res.get("data") or []
        url, body = res.get("nextUri"), None
    return rows

frm = date.fromisoformat(env("FROM_DT")).strftime("%Y%m%d")
to = date.fromisoformat(env("TO_DT")).strftime("%Y%m%d")
src = env("SRC_SYS_CD").replace("'", "''")

rows = presto(f"""
SELECT src_tbl, src_cols, incr_col, tgt_schema, tgt_tbl
FROM {env("META_TABLE")}
WHERE src_sys_cd = '{src}' AND use_yn = 'Y'
ORDER BY exec_ord
""")
if not rows:
    raise SystemExit("메타 테이블에 대상이 없습니다")

out = []
for src_tbl, src_cols, incr_col, tgt_schema, tgt_tbl in rows:
    where = f"{incr_col} >= '{frm}' AND {incr_col} < '{to}'" if incr_col else "1=1"
    out.append({"src_tbl": src_tbl, "src_cols": src_cols, "where_cond": where,
                "tgt_schema": tgt_schema, "tgt_tbl": tgt_tbl})

with open(os.environ["target_list_PATH"], "w") as f:
    json.dump(out, f, ensure_ascii=False)
print(json.dumps(out, ensure_ascii=False, indent=1))
PY
```

`incr_col`이 있으면 구간 조건을, 없으면 `1=1`을 만들어 줍니다.

> **메타 조회가 막히면** 아래 한 줄로 바꿔 Loop부터 확인합니다.
>
> ```bash
> echo '[{"src_tbl":"dbo.TB_CODE","src_cols":"CODE AS code, CODE_NM AS code_nm","where_cond":"1=1","tgt_schema":"lims_test_schema","tgt_tbl":"tb_code"}]' > "$target_list_PATH"
> ```

### 6-4. 노드 ② Loop in sequence

List input에 ①의 출력 `target_list`를 선택합니다.

### 6-5. 노드 ③ Run DataStage job (Loop 안)

| Job 파라미터 | 값을 가져올 곳 |
|---|---|
| `src_tbl`, `src_cols`, `where_cond`, `tgt_schema`, `tgt_tbl` | Loop의 현재 항목 |
| `base_dt`, `btch_id`, `src_sys_cd` | 파이프라인 파라미터 |

### 6-6. 실행

4·5번에서 테스트한 데이터를 비우고 **처음부터 파이프라인으로 세 번** 실행합니다. 테스트 데이터만 들어 있는지 확인한 뒤 지우세요.

```sql
DELETE FROM iceberg.lims_test_schema.tb_result;
```

| 실행 | `base_dt` | `from_dt` | `to_dt` | `btch_id` |
|---|---|---|---|---|
| 1 | 2026-12-15 | 1900-01-01 | 2026-12-16 | DEMO_01 |
| 2 | 2026-12-16 | 2026-12-16 | 2026-12-17 | DEMO_02 |
| 3 | 2026-12-17 | 2026-12-17 | 2026-12-18 | DEMO_03 |

## 7. 고객에게 보여주기

3회차는 남겨두고 **고객 앞에서 실행**하면 쌓이는 모습이 바로 보입니다.

1. 원천 건수와 RAW에 이미 쌓인 1·2회차 건수
2. 파이프라인 3회차 실행
3. 5번의 날짜별 건수 조회 → 한 줄 늘어난 것 확인
4. 샘플 10건 조회로 원천과 값 비교

**미리 말해둘 것**

- 수정일시 기준이라 원천에서 **삭제된 행은 반영되지 않음**
- RAW는 변경 이력을 쌓는 곳이라 같은 키가 여러 번 나올 수 있음. 최신 한 건 정리는 BRONZE에서 함
- 데모에서는 수집 구간을 직접 입력함. 운영에서는 마지막 성공 지점부터 자동 계산

**전날 확인**

- [ ] 1·2회차 적재 상태, 3회차 구간에 데이터가 있는지
- [ ] 화면에 접속 정보나 개인정보가 안 보이는지
- [ ] 실행이 실패할 때를 대비한 성공 화면 캡처

## 안 될 때

| 증상 | 먼저 볼 곳 |
|---|---|
| 쓰기 모드가 안 보임 | 테이블 조치를 Append로 변경 |
| 원천 컬럼이 비어 있음 | RCP, `src_cols`의 소문자 별칭 |
| 적재 0건 | 구간에 데이터가 있는지, 테이블명 오타 |
| 같은 날짜 건수가 두 배 | 이전 SQL 동작 여부 |
| Bash 노드에서 인증서 오류 | 사내 인증서 파일 경로를 `PRESTO_CA_FILE` 환경 변수로 추가 |
| Bash 노드 보안 검사 오류 | 스크립트 안의 `ls` 같은 글자가 걸렸을 수 있음. 오류 문구 확인 |
| Loop에서 항목 값을 못 고름 | 출력 변수가 리스트 타입인지 |
