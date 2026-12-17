# job 설정: 파이프라인 노드 3개

## ⭐ 지금 복사할 코드

Run Bash script 노드 → 입력 → **스크립트 코드**에 넣고 실행합니다. 메타 테이블을 조회할 때 쓸 도구가 있는지 확인하는 코드입니다.

```bash
echo "START"
for t in python3 python curl jq java cpdctl psql; do
  p=$(command -v $t || true)
  echo "$t = ${p:-NONE}"
done
echo "END"
```

Bash 노드 로그에서 `START`부터 `END`까지 확인합니다.

> 아래 내용은 파라미터를 `base_dt`, `tgt_schema`, `tgt_tbl`, `where_cond` 중심으로 줄이기 전 버전입니다. 위 결과가 나오면 메타 조회 코드와 함께 고칩니다.

---

파이프라인 `PL_DEMO_RAW`의 노드 3개를 위에서부터 순서대로 설정합니다. ETL Flow와 그 Job은 이미 만들어져 있다고 봅니다.

```
[① Run Bash script] ──▶ [② Loop in sequence]
   대상 목록 만들기          └─ 안쪽: [③ Run DataStage job]
                                      ETL 실행
```

> 테이블·컬럼 이름은 예시입니다. 실제 이름으로 바꿔 쓰고, 실제 이름과 접속 정보는 이 public 저장소에 적지 않습니다.
> 메뉴 이름은 문서 기준이라 화면과 조금 다를 수 있습니다. 다르면 이 파일을 고칩니다.

## 진행 순서

| 단계 | 할 일 | 상태 |
|---|---|---|
| **A** | 목록을 **직접 적어서** 테이블 1개 실행 | ⬜ |
| B | 목록에 테이블 1개 더 추가 → Loop가 2번 도는지 확인 | ⬜ |
| C | 목록을 **메타 테이블에서 읽도록** 교체 | ⬜ |

A가 되기 전에는 C로 가지 않습니다. 오류가 났을 때 메타 조회 문제인지 Loop 문제인지 구분하기 위해서입니다.

---

## 0. 파이프라인 파라미터 만들기

파이프라인 캔버스 위쪽의 **전역 오브젝트(Global objects)** → **파이프라인 매개변수**에서 만듭니다. ETL Flow에 만든 파라미터와는 **별개**입니다.

| 이름 | 유형 | 기본값 |
|---|---|---|
| `base_dt` | String | 비움 (실행할 때 `2026-12-17` 형식으로 입력) |
| `btch_id` | String | `DEMO_01` |
| `src_sys_cd` | String | `LIMS2` |

---

## ① Run Bash script

노드를 더블클릭하면 설정 창이 열립니다.

### 입력

| 항목 | 값 |
|---|---|
| 스크립트 코드 | 아래 코드. 입력 방식은 **직접 입력(인라인)** |
| 환경 변수 | A, B단계에서는 비움 |
| 나머지 | 기본값 |

**복사할 코드 (A단계)**

```bash
echo '[{"src_tbl":"dbo.TB_RESULT","src_cols":"RESULT_ID AS result_id, UPD_DT AS upd_dt","where_cond":"1=1","tgt_schema":"lims2","tgt_tbl":"tb_result"}]' > "$target_list_PATH"
cat "$target_list_PATH"
```

| 바꿀 값 | 넣을 것 |
|---|---|
| `src_tbl` | 원천 테이블. `스키마.테이블` |
| `src_cols` | **모든 컬럼**을 `원천이름 AS 소문자이름`으로. 한 줄로 |
| `where_cond` | `1=1` |
| `tgt_schema` | `lims2` |
| `tgt_tbl` | Iceberg 테이블 이름. 소문자 |

- 바깥쪽 작은따옴표 `'`와 안쪽 큰따옴표 `"`를 지우거나 둥근 따옴표로 바꾸지 않습니다.
- 값 안에 작은따옴표가 들어가면 깨집니다. 조건에 날짜가 필요하면 C단계 스크립트를 씁니다.

### 출력

**출력 변수(Output variables)** 에 추가합니다.

| 이름 | 유형 |
|---|---|
| `target_list` | **List(목록)** |

코드의 `$target_list_PATH`는 이 이름에 `_PATH`를 붙인 것입니다. 이름을 바꾸면 코드도 같이 바꿉니다.

### 여기까지 확인

①만 놓고 실행했을 때 로그에 목록이 찍히면 됩니다.

---

## ② Loop in sequence

| 항목 | 값 |
|---|---|
| 반복 방식 | **목록 입력(List input)**. 범위(Range)나 텍스트 입력이 아님 |
| 목록 값 | **다른 노드에서 선택** → `Run Bash script` → `target_list` |
| 나머지 | 기본값 |

- ①에서 ②로 선이 이어져 있어야 ①이 선택 목록에 나옵니다.
- 목록 1건이 반복 1회입니다. 1건만 넣었으면 한 번만 돕니다.

---

## ③ Run DataStage job (Loop 안쪽)

### 실행할 Job

**DataStage 작업** 칸에서 ETL Flow의 Job을 고릅니다. 목록에 없으면 ETL Flow에서 컴파일하고 Job을 먼저 만듭니다.

### 로컬 매개변수 값

ETL Flow에 만든 파라미터 8개가 보입니다. 하나씩 값의 출처를 지정합니다.

| ETL 파라미터 | 가져올 곳 | 고를 값 |
|---|---|---|
| `src_tbl` | Loop의 현재 항목 | `src_tbl` |
| `src_cols` | Loop의 현재 항목 | `src_cols` |
| `where_cond` | Loop의 현재 항목 | `where_cond` |
| `tgt_schema` | Loop의 현재 항목 | `tgt_schema` |
| `tgt_tbl` | Loop의 현재 항목 | `tgt_tbl` |
| `base_dt` | 파이프라인 매개변수 | `base_dt` |
| `btch_id` | 파이프라인 매개변수 | `btch_id` |
| `src_sys_cd` | 파이프라인 매개변수 | `src_sys_cd` |

- **Loop의 현재 항목**: 입력 방식을 **다른 노드에서 선택**으로 바꾸고 Loop 노드를 고릅니다.
- 8개가 안 보이면 ETL Flow에 파라미터를 만든 뒤 **저장, 컴파일하고 Job을 다시 확인**합니다.
- 파라미터를 안 만든 항목은 여기에도 안 나옵니다. 이때는 ETL에 직접 적은 값이 쓰여서 **테이블이 바뀌지 않습니다.**

값 하나의 길이는 이름을 포함해 2KB까지입니다. 컬럼이 아주 많은 테이블은 데모에서 뺍니다.

---

## 실행

1. 저장
2. 실행 → `base_dt`에 날짜 입력, `btch_id`는 실행마다 다르게
3. DBeaver에서 확인

```sql
SELECT base_dt, btch_id, count(*) AS cnt
FROM raw_iceberg.lims2.tb_result
GROUP BY base_dt, btch_id
ORDER BY base_dt;
```

- 원천이 운영 서버라 ETL에 `TOP 500`과 행 한계 500을 넣은 상태입니다. 최대 500건이 정상입니다.
- 타겟의 이전 SQL이 비어 있으면 **같은 `base_dt`로 다시 실행할 때 중복으로 쌓입니다.** 다른 날짜로 실행하거나, 이전 SQL에 DELETE를 넣고 나서 실행합니다.

---

## B단계. 테이블 하나 더

①의 코드만 바꿉니다. 추가할 테이블의 DDL을 먼저 실행해 둡니다.

```bash
echo '[{"src_tbl":"dbo.TB_RESULT","src_cols":"RESULT_ID AS result_id, UPD_DT AS upd_dt","where_cond":"1=1","tgt_schema":"lims2","tgt_tbl":"tb_result"},{"src_tbl":"dbo.TB_CODE","src_cols":"CODE AS code, CODE_NM AS code_nm","where_cond":"1=1","tgt_schema":"lims2","tgt_tbl":"tb_code"}]' > "$target_list_PATH"
cat "$target_list_PATH"
```

ETL이 **두 번** 실행되고 두 테이블에 각각 들어가면 성공입니다.

---

## C단계. 메타 테이블에서 읽기

### C-1. python3 확인

①의 코드를 잠시 아래로 바꿔 실행합니다. 목록을 만들지 않으므로 ①만 따로 돌려야 합니다.

```bash
command -v python3 && python3 --version
```

버전이 안 나오면 아래 스크립트는 쓸 수 없습니다. 다른 방법을 정해서 이 파일을 고칩니다.

### C-2. 메타 테이블

[DEMO.md 6-1](DEMO.md#6-메타-테이블과-파이프라인)의 DDL과 INSERT를 DBeaver에서 실행합니다.

### C-3. 파이프라인 파라미터 2개 추가

| 이름 | 유형 | 예시 |
|---|---|---|
| `from_dt` | String | `2026-12-17` (구간 시작, 포함) |
| `to_dt` | String | `2026-12-18` (구간 끝, 제외) |

### C-4. ①의 환경 변수

| 이름 | 값 |
|---|---|
| `PRESTO_URL` | `https://<엔진 호스트>:<포트>` (DBeaver에 넣은 값) |
| `PRESTO_USER` | watsonx.data 계정 |
| `PRESTO_PASSWORD` | 암호화(Encrypted) 매개변수로 연결. 코드에 직접 쓰지 않음 |
| `META_TABLE` | `raw_iceberg.etl_demo.etl_tbl_meta` |
| `SRC_SYS_CD` | 파이프라인 매개변수 `src_sys_cd` |
| `FROM_DT` | 파이프라인 매개변수 `from_dt` |
| `TO_DT` | 파이프라인 매개변수 `to_dt` |

### C-5. ①의 스크립트 교체

출력 변수 `target_list`와 ②, ③은 그대로 둡니다.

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

메타에 `incr_col`이 있으면 날짜 구간 조건을, 없으면 `1=1`을 만듭니다. 가짜 Presto 서버로만 테스트했고 실제 환경에서는 확인 전입니다.

---

## 안 될 때

| 증상 | 먼저 볼 곳 |
|---|---|
| 출력 변수에 List 유형이 없음 | 보이는 유형 이름 확인 |
| ②에서 `target_list`가 안 보임 | ①과 ②가 선으로 이어졌는지, 출력 변수를 저장했는지 |
| Loop가 한 번도 안 돎 | ① 로그에 목록이 찍혔는지, 유형이 List인지 |
| JSON 또는 parse 오류 | 따옴표가 빠졌거나 둥근 따옴표로 바뀜 |
| ③에서 항목 값을 못 고름 | 화면에 보이는 선택지 이름 확인 |
| ③이 바로 실패 | ETL Job을 **단독으로** 실행했을 때 성공하는지 |
| 원천 테이블이 안 바뀜 | ETL의 SQL과 타겟이 `#src_tbl#`, `#tgt_tbl#`로 되어 있는지 |
| 건수가 두 배 | 같은 `base_dt`로 다시 실행함. 이전 SQL의 DELETE 확인 |
| 보안 검사 오류 (Bash) | 코드 안의 `ls` 같은 글자가 걸렸을 수 있음. 오류 문구 확인 |
| 인증서 오류 (C단계) | 인증서 파일 경로를 `PRESTO_CA_FILE` 환경 변수로 추가 |
