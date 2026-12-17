# job 설정: 파이프라인 노드

> ⭐ **지금 할 것: [10. 테이블 6개 한 번에 돌리기](#10-테이블-6개-한-번에-돌리기)** (맨 아래)

```
[① Run Bash script] ──▶ [② Loop in sequence]
  메타 테이블 SELECT         └─ 안쪽: [쪼개기 Bash] ──▶ [③ Run DataStage job]
  → 대상 목록 6개                   1개를 값 3개로        ETL 실행
```

메타 테이블에서 대상 목록을 읽어, 한 줄마다 `tgt_schema`, `tgt_tbl`, `where_cond`, `base_dt`를 ETL에 보냅니다.

> **현재 위치(임시):** 카탈로그 `iceberg`, 스키마 `lims_test_schema`. 메타 테이블과 적재할 테이블 모두 여기에 둡니다. 정식 위치가 정해지면 메타의 `tgt_schema`, ETL의 카탈로그, 스크립트의 SQL을 바꿉니다.

> public 저장소입니다. 실제 주소, 계정, 비밀번호, 인증서, 테이블 이름은 이 파일에 적지 않습니다.

## 진행 순서

| 순서 | 할 일 | 상태 |
|---|---|---|
| 0 | Bash 노드에 있는 도구 확인 | ✅ `curl`, `jq`, `cpdctl` 있음 / `python3`, `java`, `psql` 없음 |
| 1 | [메타 테이블 만들기](#1-메타-테이블-만들기) | ✅ 테이블 6개 등록 |
| 2 | [파이프라인 매개변수](#2-파이프라인-매개변수) | 진행 중 (`base_dt`, `btch_id` 확인) |
| 3 | [① Run Bash script](#3--run-bash-script) | ✅ 메타 조회 성공, 테이블 6개 출력 |
| 4 | [② Loop in sequence](#4--loop-in-sequence) | ✅ `target_list` 연결 |
| 4-1 | [Loop 안의 쪼개기 노드](#4-1-loop-안에-쪼개기-노드-추가) | ✅ |
| 5 | [ETL Flow 맞추기](#5-etl-flow-맞추기) | ⬜ |
| 6 | [③ Run DataStage job](#6--run-datastage-job) | ✅ 파라미터 전달 확인 |
| 7 | [실행과 확인](#7-실행과-확인) | 적재 단계에서 숫자 오류 |
| 8 | [숫자 오류 고치기](#8-숫자-오류-고치기-컬럼-순서-맞추기) | ✅ 테이블 1개 적재 성공 |
| 9 | [적재 후 값 확인](#9-적재-후-확인된-것) | `base_dt` ✅ / 컬럼 순서 ✅ / `ld_dtm` 시간 확인 중 |
| 10 | [테이블 6개 한 번에](#10-테이블-6개-한-번에-돌리기) | ⬜ 지금 여기 |

---

## 1. 메타 테이블 만들기

DBeaver(Presto)에서 실행합니다. 데모용 임시 테이블입니다.

`type_converting`으로 만든 DDL은 `raw_iceberg.lims2.`로 시작하므로, 적재할 테이블의 DDL도 실행 전에 `iceberg.lims_test_schema.`로 바꿉니다.

```sql
CREATE TABLE IF NOT EXISTS iceberg.lims_test_schema.etl_tbl_meta (
    src_sys_cd varchar,
    tgt_schema varchar,
    tgt_tbl    varchar,
    where_cond varchar,
    use_yn     varchar
) WITH (format = 'PARQUET');
```

**처음에는 테이블 1개만** 넣습니다. `tgt_tbl`은 원천 테이블명을 소문자로 바꾼 것이고, Iceberg DDL의 이름과 같아야 합니다.

```sql
INSERT INTO iceberg.lims_test_schema.etl_tbl_meta VALUES
('LIMS2', 'lims_test_schema', '실제테이블명소문자', '1=1', 'Y');
```

## 2. 파이프라인 매개변수

파이프라인 캔버스 위쪽 **전역 오브젝트(Global objects)** 에서 만듭니다.

| 이름 | 유형 | 기본값 |
|---|---|---|
| `base_dt` | String | 비움 (실행할 때 `2026-12-17` 형식으로 입력) |
| `btch_id` | String | `DEMO_01` |
| `presto_password` | **Encrypted(암호화)** | **API 키** (API 키로 접속할 때) 또는 비밀번호 |

API 키와 비밀번호는 스크립트에 직접 쓰지 않습니다. API 키를 **새로 생성하면 기존 키가 폐기**되어 만들어 둔 연결이 끊길 수 있으므로, 연결 asset에 쓴 키를 그대로 씁니다.

## 3. ① Run Bash script

### 입력 → 환경 변수

**DBeaver의 Presto 연결에 넣은 값을 그대로** 씁니다.

| 이름 | 값 |
|---|---|
| `PRESTO_URL` | `https://<DBeaver의 호스트>:<포트>` |
| `PRESTO_USER` | API 키로 접속: **`ibmlhapikey_로그인아이디`** / 비밀번호로 접속: 로그인 아이디 |
| `PRESTO_PASSWORD` | 파이프라인 매개변수 `presto_password` 선택 |

### 입력 → 스크립트 코드

**고칠 곳은 맨 위 인증서 한 군데**입니다. 연결 asset에 넣은 인증서를 `BEGIN` 줄부터 `END` 줄까지 통째로 바꿔 넣습니다.

```bash
set -eu

# 1) SSL 인증서: 연결 asset에 넣은 것과 같은 내용
cat > /tmp/wxd_ca.pem <<'PEM'
-----BEGIN CERTIFICATE-----
여기에 인증서 내용을 그대로 붙여 넣기
-----END CERTIFICATE-----
PEM

# 2) 메타 테이블 조회 SQL
SQL="SELECT tgt_schema, tgt_tbl, where_cond
FROM iceberg.lims_test_schema.etl_tbl_meta
WHERE src_sys_cd = 'LIMS2' AND use_yn = 'Y'
ORDER BY tgt_tbl"

# 3) 여기부터는 고치지 않음
PW="$PRESTO_PASSWORD"
if [ -f "$PW" ]; then PW=$(cat "$PW"); fi
ESC=$(printf '%s' "$PRESTO_USER:$PW" | sed 's/[\\"]/\\&/g')

call() {
  printf 'user = "%s"\n' "$ESC" | curl -sS -f --max-time 60 \
    --cacert /tmp/wxd_ca.pem -K - -H "X-Presto-User: $PRESTO_USER" "$@"
}

RES=$(call -X POST --data-binary "$SQL" "${PRESTO_URL%/}/v1/statement") || { echo "호출 실패: $RES"; exit 1; }
ROWS='[]'
while true; do
  ERR=$(printf '%s' "$RES" | jq -r '.error.message // empty')
  if [ -n "$ERR" ]; then echo "Presto 오류: $ERR"; exit 1; fi
  ROWS=$(printf '%s' "$RES" | jq -c --argjson r "$ROWS" '$r + (.data // [])')
  NEXT=$(printf '%s' "$RES" | jq -r '.nextUri // empty')
  if [ -z "$NEXT" ]; then break; fi
  RES=$(call "$NEXT") || { echo "호출 실패: $RES"; exit 1; }
done

LIST=$(printf '%s' "$ROWS" | jq -c 'map({tgt_schema: .[0], tgt_tbl: .[1], where_cond: .[2]})')
if [ "$LIST" = "[]" ]; then echo "대상 테이블이 없습니다"; exit 1; fi
printf '%s' "$LIST" > "$target_list_PATH"
echo "대상: $LIST"
```

### 출력 → 출력 변수

| 이름 | 유형 |
|---|---|
| `target_list` | **List(목록)** |

이름이 다르면 스크립트의 `$target_list_PATH`도 같이 바꿔야 합니다.

### 확인

실행 후 로그에 아래처럼 나오면 성공입니다.

```
대상: [{"tgt_schema":"lims_test_schema","tgt_tbl":"...","where_cond":"1=1"}]
```

| 로그 | 원인 |
|---|---|
| `error setting certificate file` | 인증서를 안 바꿨거나 줄이 빠짐 |
| `SSL certificate problem` | 엔진 주소의 인증서가 아님. 엔진 주소를 브라우저로 열어 다시 받음 |
| `returned error: 401` | `PRESTO_USER`에 `ibmlhapikey_`가 빠졌는지, API 키 또는 비밀번호 |
| `Could not resolve host`, 시간 초과 | `PRESTO_URL`의 주소, 포트 |
| `Presto 오류: ... does not exist` | 메타 테이블 이름 |
| `대상 테이블이 없습니다` | 메타 테이블에 `LIMS2`, `use_yn = 'Y'` 행이 없음 |
| `unbound variable` | 환경 변수나 출력 변수 이름이 다름 |

2026-12-17 실제 환경에서 메타 테이블 조회에 성공했습니다.

## 4. ② Loop in sequence

| 항목 | 값 |
|---|---|
| 반복 방식 | **목록 입력(List input)** |
| 목록 값 | **다른 노드에서 선택** → `Run Bash script` → `target_list` |

## 4-1. Loop 안에 쪼개기 노드 추가

Loop의 출력에 **카운터와 항목만** 보이고 `tgt_tbl` 같은 이름이 따로 나오지 않아서, 항목 한 줄을 세 값으로 나누는 Bash 노드를 하나 더 둡니다. Loop는 `{"tgt_schema":..., "tgt_tbl":..., "where_cond":...}` 한 덩어리를 넘기는데, ETL은 칸이 세 개로 나뉘어 있기 때문입니다.

Loop **안쪽**에 Run Bash script를 추가하고 Run DataStage job **앞에** 연결합니다.

```
Loop 안쪽: [Run Bash script: 쪼개기] ──▶ [Run DataStage job]
```

**입력 → 환경 변수**

| 이름 | 값 |
|---|---|
| `ITEM` | **다른 노드에서 선택** → Loop 노드 → **항목(item)** |

**입력 → 스크립트 코드** (고칠 곳 없음)

```bash
echo "ITEM=$ITEM"
pick() { printf '%s' "$ITEM" | jq -j "(fromjson? // .) | .$1"; }
pick tgt_schema > "$tgt_schema_PATH"
pick tgt_tbl    > "$tgt_tbl_PATH"
pick where_cond > "$where_cond_PATH"
echo "schema=$(cat "$tgt_schema_PATH") table=$(cat "$tgt_tbl_PATH") where=$(cat "$where_cond_PATH")"
```

**출력 → 출력 변수** (모두 String)

`tgt_schema`, `tgt_tbl`, `where_cond`

로그에 `schema=... table=... where=...`가 테이블마다 나오면 성공입니다.

## 5. ETL Flow 맞추기

ETL Flow의 로컬 매개변수는 아래 6개입니다. `src_tbl`, `src_cols`는 쓰지 않습니다. 모두 String입니다.

`tgt_schema`, `tgt_tbl`, `where_cond`, `base_dt`, `btch_id`, `src_sys_cd`

**Microsoft SQL Server → 선택 명령문**

> `SELECT *`로는 적재에서 숫자 오류가 났습니다. 실제 SQL은 [8번](#8-숫자-오류-고치기-컬럼-순서-맞추기)을 씁니다.

```sql
SELECT TOP 500 *
FROM dbo.#tgt_tbl#
WHERE #where_cond#
```

원천이 운영 서버라 500건으로 제한한 상태입니다. 실제 적재 때는 `TOP 500`과 행 한계를 지웁니다.

**IBM watsonx.data Presto**

| 항목 | 값 |
|---|---|
| 테이블 조치 / 쓰기 모드 | Append / Ingest |
| **파티션 컬럼** | **`base_dt`** (비워두면 `base_dt`가 NULL로 들어감) |
| 카탈로그 / 스키마 / 테이블 | `iceberg` / `#tgt_schema#` / `#tgt_tbl#` |

고친 뒤 **저장 → 컴파일 → Job 만들기**까지 합니다.

## 6. ③ Run DataStage job

Loop **안쪽**에 있어야 합니다. ETL의 Job을 고르고 매개변수 값을 연결합니다.

| ETL 파라미터 | 가져올 곳 |
|---|---|
| `tgt_schema` | 다른 노드에서 선택 → **쪼개기 노드** → `tgt_schema` |
| `tgt_tbl` | 다른 노드에서 선택 → **쪼개기 노드** → `tgt_tbl` |
| `where_cond` | 다른 노드에서 선택 → **쪼개기 노드** → `where_cond` |
| `base_dt` | 파이프라인 매개변수 |
| `btch_id` | 파이프라인 매개변수 |
| `src_sys_cd` | ETL 기본값 (`LIMS2`) |

6개가 안 보이면 ETL Flow를 저장, 컴파일한 뒤 다시 엽니다.

## 7. 실행과 확인

`base_dt`를 넣고 실행합니다. **노드 캐싱은 사용 안 함**으로 둡니다. 켜져 있으면 메타를 바꿔도 예전 목록을 쓸 수 있습니다.

```sql
SELECT base_dt, btch_id, count(*) AS cnt
FROM iceberg.lims_test_schema.실제테이블명소문자
GROUP BY base_dt, btch_id
ORDER BY base_dt;

SELECT * FROM iceberg.lims_test_schema.실제테이블명소문자 LIMIT 10;
```

- [ ] 건수가 500건 이하로 들어옴
- [ ] 원천 컬럼이 비어 있지 않음. 비어 있으면 `SELECT *`의 대문자 컬럼명 문제일 수 있으므로 소문자 별칭을 쓴 컬럼 목록으로 바꿈
- [ ] 날짜를 바꿔 다시 실행하면 한 줄 늘어남

이전 SQL이 비어 있으면 **같은 `base_dt`로 다시 실행할 때 중복**으로 쌓입니다.

1개가 되면 메타에 테이블을 추가하고 다시 실행합니다. ETL이 테이블 수만큼 실행되면 완성입니다. 추가할 테이블의 DDL은 먼저 실행해 둡니다.

---

## 8. 숫자 오류 고치기: 컬럼 순서 맞추기

**증상**

- `NumberFormatException: For input string: "DEMO_01"`
- `Character N is neither a decimal digit number ...`

**원인(추정):** Ingest가 컬럼을 이름이 아니라 **순서대로** 넣어서, 글자가 옆의 숫자 컬럼으로 들어갑니다. 보내는 컬럼 순서를 Iceberg 테이블과 똑같이 맞춥니다.

고칠 곳은 **ETL Flow의 노드 2개**입니다. 파이프라인은 고치지 않습니다.

### 8-1. DBeaver(Presto)에서 컬럼 목록 뽑기

`테이블명`만 바꿔서 실행하고, 나온 결과 한 줄을 복사합니다.

```sql
SELECT array_join(array_agg('[' || column_name || '] AS ' || column_name ORDER BY ordinal_position), ', ') AS src_cols
FROM iceberg.information_schema.columns
WHERE table_schema = 'lims_test_schema'
  AND table_name = '테이블명'
  AND column_name NOT IN ('btch_id', 'base_dt', 'ld_dtm', 'src_sys_cd')
```

### 8-2. Microsoft SQL Server 노드 → 선택 명령문

전부 지우고 아래를 넣은 뒤, `여기에_붙여넣기` 자리에 8-1의 결과를 넣습니다. 뒤의 쉼표는 남깁니다.

```sql
SELECT TOP 500
       여기에_붙여넣기,
       '#btch_id#' AS btch_id,
       CAST('#base_dt#' AS date) AS base_dt,
       CAST(SYSDATETIME() AS datetime2(6)) AS ld_dtm,
       '#src_sys_cd#' AS src_sys_cd
FROM dbo.#tgt_tbl#
WHERE #where_cond#
```

- 컬럼이 소문자여도 됩니다. 이 DB는 대소문자를 구분하지 않습니다.
- 끝에 세미콜론을 넣지 않습니다.

### 8-3. Transformer 노드 → 출력

`btch_id`, `base_dt`, `ld_dtm`, `src_sys_cd` 4개를 **삭제**하고 RCP만 켜 둡니다. 이제 SQL에서 만들기 때문입니다.

컬럼이 없다는 컴파일 오류가 나면 Transformer를 지우고 SQL Server와 watsonx.data를 바로 잇습니다.

### 8-4. 저장 → 컴파일 → 파이프라인 실행

컴파일하지 않으면 예전 SQL로 실행됩니다. 컬럼 목록이 한 테이블 전용이므로 **메타에서 그 테이블 1개만 `use_yn = 'Y'`** 여야 합니다.

### 8-5. 결과 보기

| 결과 | 뜻 |
|---|---|
| 성공 | 순서 문제가 맞음. 아래 조회로 값 확인 |
| 또 숫자 오류 | DDL 타입이 실제와 다름. 글자 컬럼이 숫자로 만들어졌는지 확인 |
| `Invalid column name` | DDL과 원천의 컬럼 이름이 다름 |

```sql
SELECT * FROM iceberg.lims_test_schema.테이블명 LIMIT 5
```

원천의 같은 행과 비교해 **컬럼마다 맞는 값**이 들어 있는지 봅니다. 순서대로 넣는 방식이면 오류 없이 옆 칸에 들어갈 수도 있습니다.

성공하면 컬럼 목록을 첫 번째 Bash 노드가 테이블마다 자동으로 뽑아 넘기도록 바꿉니다.

---

## 9. 적재 후 확인된 것

| 항목 | 결과 |
|---|---|
| 컬럼 순서 | **Ingest는 이름이 아니라 순서대로 넣음 (2026-12-17 시험으로 확인).** 이름을 그대로 두고 1번, 2번 컬럼 자리만 바꾸니 숫자 변환 오류가 남. 타입이 같은 컬럼끼리 어긋나면 **오류 없이 잘못 들어가므로** `SELECT *`는 쓰지 않음 |
| 관리 컬럼 4개 | SQL에서 만듦. Transformer에서 추가하면 맨 앞에 붙어 어긋남. 10번부터는 Iceberg 컬럼 순서 그대로 조립 |
| 쓰기 모드 비교 | **Insert(삽입)는 이름으로 맞춤.** 1번, 2번 컬럼 자리를 바꿔 보내도 제자리에 들어감 (2026-12-17 시험). Presto를 거치므로 대량 적재 속도는 Ingest와 비교 필요 |
| `base_dt`가 NULL | 타겟 노드의 **파티션 컬럼에 `base_dt`** 를 넣어 해결 |
| `ld_dtm` 시간 | 한국 시간으로 보냈는데 **5시간 이르게** 저장됨. Run DataStage job 노드의 환경 변수에 `TZ` = `UTC`를 추가함. 결과 확인 전 |

원천의 날짜시간 컬럼도 같은 영향을 받을 수 있으므로, 시간 문제를 해결하기 전에는 날짜시간 컬럼이 있는 테이블의 적재 결과를 믿지 않습니다.

---

## 10. 테이블 6개 한 번에 돌리기

8번에서 손으로 붙여 넣던 컬럼 목록을 첫 번째 Bash가 **Iceberg 컬럼 순서대로 SELECT 전체를 조립**해서 `col_list`로 넘깁니다. 관리 컬럼 4개도 Iceberg에 있는 위치 그대로 들어가므로, 관리 컬럼이 앞에 있든 뒤에 있든 순서가 맞습니다. 배경은 [설계_스키마변경.md](설계_스키마변경.md)를 봅니다.

| 순서 | 어디 | 할 일 |
|---|---|---|
| 10-1 | 첫 번째 Bash | 환경 변수 3개 추가, 코드 세 군데 교체 |
| 10-2 | 쪼개기 Bash | 코드 교체, 출력 변수 `col_list` 추가 |
| 10-3 | ETL Flow | 매개변수 `col_list` 추가, SQL 교체, 컴파일 |
| 10-4 | Run DataStage job | `col_list` 연결 |
| 10-5 | 실행 | 2개 먼저, 그다음 6개 |

### 10-1. 첫 번째 Bash (Loop 밖)

**환경 변수 3개 추가**

| 이름 | 값 |
|---|---|
| `BASE_DT` | 파이프라인 매개변수 `base_dt` |
| `BTCH_ID` | 파이프라인 매개변수 `btch_id` |
| `SRC_SYS_CD` | `LIMS2` (직접 입력) |

인증서는 그대로 두고 아래 세 군데를 바꿉니다.

**① `SQL="SELECT`부터 `ORDER BY ...tgt_tbl"`까지를 교체**

```bash
SQL="SELECT m.tgt_schema, m.tgt_tbl, m.where_cond,
       array_join(array_agg(c.column_name ORDER BY c.ordinal_position), ',')
FROM iceberg.lims_test_schema.etl_tbl_meta m
LEFT JOIN iceberg.information_schema.columns c
  ON c.table_schema = m.tgt_schema
 AND c.table_name = m.tgt_tbl
WHERE m.src_sys_cd = '$SRC_SYS_CD' AND m.use_yn = 'Y'
GROUP BY m.tgt_schema, m.tgt_tbl, m.where_cond
ORDER BY m.tgt_tbl"
```

**② `# 3) 여기부터는 고치지 않음` 바로 아래에 두 줄 추가**

```bash
case "$BASE_DT" in [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]) ;; *) echo "BASE_DT 형식 오류: '$BASE_DT' (예: 2026-12-17)"; exit 1;; esac
case "$BTCH_ID$SRC_SYS_CD" in *"'"*) echo "BTCH_ID, SRC_SYS_CD에 작은따옴표를 쓸 수 없음"; exit 1;; esac
```

**③ `LIST=$(printf`로 시작하는 줄을 교체.** 이미 `NODDL=`이 있는 버전이면 `NODDL=`부터 `bytes"'`로 끝나는 줄까지를 교체합니다.

```bash
NODDL=$(printf '%s' "$ROWS" | jq -r '[.[] | select((.[3] // "") == "") | .[1]] | join(", ")')
if [ -n "$NODDL" ]; then echo "Iceberg에 테이블이 없음(DDL 먼저 실행): $NODDL"; exit 1; fi
LIST=$(printf '%s' "$ROWS" | jq -c --arg b "$BTCH_ID" --arg d "$BASE_DT" --arg s "$SRC_SYS_CD" '
  map({tgt_schema: .[0], tgt_tbl: .[1], where_cond: .[2],
       col_list: (.[3] | split(",") | map(
         if   . == "btch_id"    then "'"'"'\($b)'"'"' AS btch_id"
         elif . == "base_dt"    then "CAST('"'"'\($d)'"'"' AS date) AS base_dt"
         elif . == "ld_dtm"     then "CAST(DATEADD(HOUR, 9, SYSUTCDATETIME()) AS datetime2(6)) AS ld_dtm"
         elif . == "src_sys_cd" then "'"'"'\($s)'"'"' AS src_sys_cd"
         else "[" + . + "]" end) | join(", "))})')
printf '%s' "$LIST" | jq -r '.[] | "\(.tgt_tbl): 컬럼 목록 \(.col_list | utf8bytelength) bytes"'
```

> 코드 전체를 한 번에 바꾸고 싶으면 [전체 코드](#10-6-첫-번째-bash-전체-코드)를 복사해 인증서만 다시 넣습니다.

로그에 테이블마다 `컬럼 목록 ... bytes`가 나옵니다. **2,000을 넘는 테이블은** 우선 `use_yn = 'N'`으로 뺍니다. `Iceberg에 테이블이 없음`이 나오면 그 테이블의 DDL을 먼저 실행합니다.

### 10-2. 쪼개기 Bash (Loop 안)

스크립트 전체를 교체하고, 출력 변수에 `col_list` (String)를 추가합니다.

```bash
echo "ITEM=$ITEM"
pick() { printf '%s' "$ITEM" | jq -j "(fromjson? // .) | .$1"; }
pick tgt_schema > "$tgt_schema_PATH"
pick tgt_tbl    > "$tgt_tbl_PATH"
pick where_cond > "$where_cond_PATH"
pick col_list   > "$col_list_PATH"
echo "table=$(cat "$tgt_tbl_PATH") where=$(cat "$where_cond_PATH")"
```

### 10-3. ETL Flow

1. `{#}`에서 로컬 매개변수 `col_list` (String) 추가. 기본값은 비움
2. Microsoft SQL Server 노드의 선택 명령문을 아래로 교체. 관리 컬럼은 `col_list` 안에 들어 있습니다.

```sql
SELECT TOP 500 #col_list#
FROM dbo.#tgt_tbl#
WHERE #where_cond#
```

3. 저장 → **컴파일**

### 10-4. Run DataStage job

`col_list`를 **다른 노드에서 선택 → 쪼개기 노드 → `col_list`** 로 연결합니다. 안 보이면 ETL을 컴파일한 뒤 노드를 다시 엽니다.

### 10-5. 실행

먼저 **2개만** `use_yn = 'Y'`로 두고 실행합니다. 하나는 **날짜시간 컬럼이 있는 테이블**로 고릅니다.

```sql
SELECT tgt_tbl, use_yn FROM iceberg.lims_test_schema.etl_tbl_meta;
```

2개가 되면 6개를 모두 켜고 실행합니다. 같은 `base_dt`로 다시 실행하면 중복되므로 날짜를 바꾸거나 먼저 지웁니다.

**테이블마다 확인할 것**

- [ ] 건수가 500건 이하로 들어옴
- [ ] 원천의 같은 행과 비교해 컬럼마다 맞는 값이 들어 있음
- [ ] 날짜시간 컬럼이 원천과 같은 시각임
- [ ] `base_dt`, `btch_id`, `ld_dtm`, `src_sys_cd`가 채워짐

`Invalid column name`이 나오면 DDL과 원천의 컬럼 이름이 다른 테이블이고, 숫자 오류가 나면 DDL의 타입이 실제와 다른 테이블입니다.

### 10-6. 첫 번째 Bash 전체 코드

맨 위 인증서만 연결 asset에 넣은 것으로 바꿉니다.

```bash
set -eu

# 1) SSL 인증서: 연결 asset에 넣은 것과 같은 내용
cat > /tmp/wxd_ca.pem <<'PEM'
-----BEGIN CERTIFICATE-----
여기에 인증서 내용을 그대로 붙여 넣기
-----END CERTIFICATE-----
PEM

# 2) 메타 테이블 조회 SQL
SQL="SELECT m.tgt_schema, m.tgt_tbl, m.where_cond,
       array_join(array_agg(c.column_name ORDER BY c.ordinal_position), ',')
FROM iceberg.lims_test_schema.etl_tbl_meta m
LEFT JOIN iceberg.information_schema.columns c
  ON c.table_schema = m.tgt_schema
 AND c.table_name = m.tgt_tbl
WHERE m.src_sys_cd = '$SRC_SYS_CD' AND m.use_yn = 'Y'
GROUP BY m.tgt_schema, m.tgt_tbl, m.where_cond
ORDER BY m.tgt_tbl"

# 3) 여기부터는 고치지 않음
case "$BASE_DT" in [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]) ;; *) echo "BASE_DT 형식 오류: '$BASE_DT' (예: 2026-12-17)"; exit 1;; esac
case "$BTCH_ID$SRC_SYS_CD" in *"'"*) echo "BTCH_ID, SRC_SYS_CD에 작은따옴표를 쓸 수 없음"; exit 1;; esac
PW="$PRESTO_PASSWORD"
if [ -f "$PW" ]; then PW=$(cat "$PW"); fi
ESC=$(printf '%s' "$PRESTO_USER:$PW" | sed 's/[\\"]/\\&/g')

call() {
  printf 'user = "%s"\n' "$ESC" | curl -sS -f --max-time 60 \
    --cacert /tmp/wxd_ca.pem -K - -H "X-Presto-User: $PRESTO_USER" "$@"
}

RES=$(call -X POST --data-binary "$SQL" "${PRESTO_URL%/}/v1/statement") || { echo "호출 실패: $RES"; exit 1; }
ROWS='[]'
while true; do
  ERR=$(printf '%s' "$RES" | jq -r '.error.message // empty')
  if [ -n "$ERR" ]; then echo "Presto 오류: $ERR"; exit 1; fi
  ROWS=$(printf '%s' "$RES" | jq -c --argjson r "$ROWS" '$r + (.data // [])')
  NEXT=$(printf '%s' "$RES" | jq -r '.nextUri // empty')
  if [ -z "$NEXT" ]; then break; fi
  RES=$(call "$NEXT") || { echo "호출 실패: $RES"; exit 1; }
done

NODDL=$(printf '%s' "$ROWS" | jq -r '[.[] | select((.[3] // "") == "") | .[1]] | join(", ")')
if [ -n "$NODDL" ]; then echo "Iceberg에 테이블이 없음(DDL 먼저 실행): $NODDL"; exit 1; fi
LIST=$(printf '%s' "$ROWS" | jq -c --arg b "$BTCH_ID" --arg d "$BASE_DT" --arg s "$SRC_SYS_CD" '
  map({tgt_schema: .[0], tgt_tbl: .[1], where_cond: .[2],
       col_list: (.[3] | split(",") | map(
         if   . == "btch_id"    then "'"'"'\($b)'"'"' AS btch_id"
         elif . == "base_dt"    then "CAST('"'"'\($d)'"'"' AS date) AS base_dt"
         elif . == "ld_dtm"     then "CAST(DATEADD(HOUR, 9, SYSUTCDATETIME()) AS datetime2(6)) AS ld_dtm"
         elif . == "src_sys_cd" then "'"'"'\($s)'"'"' AS src_sys_cd"
         else "[" + . + "]" end) | join(", "))})')
printf '%s' "$LIST" | jq -r '.[] | "\(.tgt_tbl): 컬럼 목록 \(.col_list | utf8bytelength) bytes"'
if [ "$LIST" = "[]" ]; then echo "대상 테이블이 없습니다"; exit 1; fi
printf '%s' "$LIST" > "$target_list_PATH"
echo "대상: $LIST"
```
