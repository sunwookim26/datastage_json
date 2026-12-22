# EQUIS (Veeva Vault) ETL 구조 — 객체 1개, ETL 하나 안에서

목표: **인증 → Meta 조회 → VQL 생성 → VQL 호출 → JSON 파싱 → Iceberg 저장**을 DataStage ETL flow 하나로.

아직 실행해서 확인하지 않은 설계안입니다. 노드마다 "확인할 것"이 되는지가 이 구조의 성립 조건이고, 안 되는 경우의 대안을 같이 적었습니다.

## 1. 전체 구조

```
[A] REST: 인증 + Meta 조회 ──→ [C] Lookup ──→ [D] Transformer: VQL 만들기 ──→ [E] REST: VQL 호출 ──→ [F] Transformer ──→ [G] Presto
     (필드 1개 = 1행)              ↑               (순차 실행, 1행 출력)           (입력 열 = VQL, sid)     (관리 컬럼 4개)     (Ingest)
                                  │
[B] Presto: Iceberg 컬럼 순서 ─────┘
     (컬럼 1개 = 1행, ordinal_position 순)
```

| 노드 | 역할 | DB 원천 ETL과 비교 |
|---|---|---|
| A | Veeva 로그인 후 객체 Meta 조회 → 필드 목록을 행으로 | 새로 추가 |
| B | Iceberg DDL의 컬럼 순서 읽기 | 파이프라인 Bash가 하던 `col_list` 역할 |
| C | Iceberg 컬럼 기준으로 Veeva 필드 상태 붙이기 | 새로 추가 |
| D | 활성 필드만 Iceberg 순서로 이어 붙여 VQL 문자열 1행 생성 | 새로 추가 |
| E | 입력 행의 VQL과 sessionId로 query 호출, `data[*]`를 행으로 | DB 원천 노드 자리 |
| F, G | 관리 컬럼 4개 + Ingest | **그대로** |

## 2. 노드별 설정

### A. REST — 인증 + Meta 조회 (입력 없음)

| 요청 | 설정 |
|---|---|
| 요청 0: 인증 | `POST https://#veeva_host#/api/v23.3/auth`, Content-Type `application/x-www-form-urlencoded`, 본문 `username=#veeva_user#&password=#veeva_pw#` |
| 요청 1: Meta | `GET https://#veeva_host#/api/v23.3/metadata/vobjects/#object#`, 헤더 `Authorization`: 요청 0 응답의 `sessionId` |

출력 열 (요청 1 응답의 `object.fields[*]` 한 건 = 한 행):

| 열 | JSON 경로 | 비고 |
|---|---|---|
| `fld_name` | `name` | |
| `fld_status` | `status` | 배열 → 문자열 (`active__v` 포함 여부만 보면 됨) |
| `fld_type` | `type` | 참고용 |
| `sid` | 요청 0의 `sessionId` | E가 쓰려면 행에 실어 보내야 함 |

확인할 것:

- [ ] 한 REST 노드 안에서 요청 0의 응답 값(`sessionId`)을 요청 1의 헤더에 쓸 수 있는지 (요청 간 변수)
- [ ] `fields` 배열을 행으로 펼칠 수 있는지
- [ ] 요청 0의 값(`sessionId`)을 출력 열로 내보낼 수 있는지

### B. Presto — Iceberg 컬럼 순서

```sql
SELECT column_name AS col_name, ordinal_position AS col_pos
FROM raw_struct.information_schema.columns
WHERE table_schema = '#tgt_schema#'
  AND table_name = '#tgt_tbl#'
  AND column_name NOT IN ('btch_id', 'base_dt', 'ld_dtm', 'src_sys_cd')
ORDER BY ordinal_position
```

### C. Lookup — Iceberg 컬럼에 Veeva 상태 붙이기

- 기준(주 입력): B (Iceberg 컬럼, 순서 유지)
- 참조: A (Veeva 필드), 키 `col_name = fld_name`
- 참조에 없으면 실패가 아니라 **계속 (빈 값)** → Veeva에 없는 컬럼은 VQL에서 빠지고 적재 시 NULL
- `sid`는 모든 행에 같은 값이라 참조 열로 함께 가져옴

### D. Transformer — VQL 문자열 만들기

- **실행 모드: 순차(Sequential)** — 모든 행을 한 곳에서 모아야 하므로. 병렬이면 노드별로 따로 이어 붙여짐
- 입력이 `col_pos` 순서인지 확인 (필요하면 앞에 Sort, 순차 모드)

단계 변수:

| 변수 | 식 |
|---|---|
| `sv_use` | `Index(fld_status, "active__v", 1) > 0` |
| `sv_list` | `If sv_use Then (If sv_list = "" Then col_name Else sv_list : ", " : col_name) Else sv_list` |

출력 (제약 조건 `LastRow()` → 마지막 행 1개만):

| 열 | 식 |
|---|---|
| `vql` | `"SELECT " : sv_list : " FROM " : object : " PAGESIZE 1000"` |
| `sid` | `sid` |

확인할 것:

- [ ] `LastRow()` 제약으로 1행만 나가는지
- [ ] VQL 길이 (최대 50,000자). 출력 열 길이를 넉넉히 (예: VarChar 50000)

### E. REST — VQL 호출 (입력 링크 = D)

| 항목 | 설정 |
|---|---|
| 요청 | `POST https://#veeva_host#/api/v23.3/query` |
| 헤더 | `Authorization`: 입력 열 `sid`, Content-Type `application/x-www-form-urlencoded`, Accept `application/json` |
| 본문 | `q=` + 입력 열 `vql` (URL 인코딩 필요) |
| 출력 | `data[*]` 한 건 = 한 행. 열은 **Iceberg DDL 순서(관리 컬럼 제외) 그대로** 정의, 각 열의 JSON 경로 = 필드 이름 |
| 페이지 | `responseDetails.next_page`가 있으면 이어서 호출 |

- VQL에서 빠진 필드(비활성, Veeva에 없음)는 JSON에 없으므로 그 열은 NULL
- 출력 열 정의가 객체마다 다르기 때문에, 객체 1개 단계에서는 직접 정의

확인할 것 (**이 구조의 핵심 조건**):

- [ ] REST 노드에 **입력 링크**를 연결할 수 있는지
- [ ] 요청 헤더·본문에서 **입력 열 값**을 참조할 수 있는지 (본문 URL 인코딩 포함)
- [ ] `next_page` 페이지 처리 기능이 있는지

### F, G. Transformer → Presto

EAM/LIMS ETL과 같음. 관리 컬럼 4개 앞에, `raw_struct`, `#tgt_schema#`, `#tgt_tbl#`, Append, Ingest, 파티션 `base_dt`, 이전 SQL DELETE.

## 3. 파라미터 (모두 String)

| 이름 | 예 | 쓰는 곳 |
|---|---|---|
| `veeva_host` | `xxx.veevavault.com` | A, E |
| `veeva_user` | | A |
| `veeva_pw` | (암호화 파라미터) | A |
| `object` | `product__v` | A, D |
| `tgt_schema` | `equis` | B, G |
| `tgt_tbl` | `product__v` | B, G |
| `src_sys_cd`, `p_base_dt`, `p_ld_dtm` | | F, G |

## 4. 안 될 때의 대안

| 막히는 곳 | 대안 |
|---|---|
| A에서 요청 간 변수 불가 | 인증을 따로 REST 노드로 두고 `sid`를 열로 넘겨 Meta REST의 입력으로 사용 (E와 같은 방식) |
| **E가 입력 열을 요청에 못 씀** | VQL 생성(A~D)을 파이프라인 Bash로 옮기고 ETL은 E~G만 (`veeva_vql_test.sh`의 1~3단계 재사용, `vql`·`sid`를 job 파라미터로) |
| D의 순차 집계가 불안정 | Aggregator 노드로 문자열 이어 붙이기 검토 |
| VQL이 길어 파라미터·열 길이 초과 | 필드가 많은 객체는 별도 처리 |

## 5. 확인 순서 (서버 여유가 있을 때)

1. `several_codes/veeva_connect/veeva_vql_test.sh`로 Veeva 쪽 확인 (Meta, 비활성 필드, VQL 성공 여부)
2. 빈 flow에서 REST 노드에 입력 링크를 연결해 보고, 요청 설정에서 입력 열을 고를 수 있는지 확인 → **E 조건 확인**
3. A만 만들어 Meta가 행으로 펼쳐지는지 (Peek 노드로 확인)
4. A~D까지 붙여 VQL 1행이 나오는지 (Peek)
5. E~G 붙여 적재

---

## 6. 진행 기록

### 2026-12-22: REST_Auth 성공, REST_Meta 진행 중

시험 flow: `REST_Auth → REST_Meta → Peek` (REST_Auth → Peek 단독은 성공)

**REST_Auth (성공한 설정)**

| 구분 | 설정 |
|---|---|
| Request | `POST https://{Vault}/api/v23.3/auth` |
| Custom headers | `Content-Type: application/x-www-form-urlencoded`, `Accept: application/json` (Default value 칸) |
| Request body | Type raw, Source text, `username=...&password=...` (한 줄, 특수문자는 % 인코딩) |
| Response body | Text, Content type `application/json` |
| Output 열 (모두 Nullable = 예, RCP 끔) | `sid` ← `RESPONSE_BODY.sessionId`, `resp_status` ← `RESPONSE_BODY.responseStatus`, `raw_json` ← `JSON.toJson(RESPONSE_BODY)` |

**알게 된 것**

| 항목 | 결과 |
|---|---|
| `RESPONSE_BODY.필드명` | **됨** (응답 JSON의 최상위 필드 꺼내기) |
| `JSON.toJson(RESPONSE_BODY)` | **됨** (응답 전체를 문자열로) |
| 자바스크립트식 함수 (`filter`, `map`, `indexOf`, `join`) | **안 됨** (오류) |
| `RESPONSE_BODY.object.fields.length` | NULL (지원 안 되거나 Meta 조회 실패 때문인지 미확인) |
| Output 열이 Nullable 아님 + 값이 NULL | job 실패 (`Cannot set NULL on the non-nullable field`) → **열은 Nullable = 예로** |
| REST_Meta에서 입력 열 참조 `링크이름.sid` | **NULL** → `Authorization` 헤더가 비어 `INVALID_SESSION_ID` |

**미해결: REST_Meta가 입력 열(sid)을 못 읽음**

내일 확인할 순서:

1. REST_Auth → REST_Meta 링크 이름을 정확히 확인 (대소문자)
2. REST_Meta Output의 시험 열(`in_sid`) Derivation을 **expression 편집기의 입력 열 목록에서 클릭해서** 넣기 → 편집기가 넣어 주는 형식이 정답
   - 편집기에 입력 열이 안 보이면: REST_Meta의 Input 탭에 링크가 잡혀 있는지 확인
3. 같은 형식으로 `Authorization` 헤더 Derivation 수정 → Meta 조회 `SUCCESS` 확인
4. 그래도 안 되면 대안: **REST 노드 하나에 요청 2개** (요청 0 인증, 요청 1 Meta)
   - 편집 화면 위쪽 **Import example → 인증 토큰(auth token) 예제**를 새 REST 노드에 불러와, 앞 요청 응답 값을 다음 요청 헤더에 쓰는 문법과 변수 설정(Control 탭)을 확인
5. Meta 조회가 되면 `raw_json`으로 필드 구조(`status` 값, 비활성 필드 존재 여부) 확인
6. 필드 목록을 한 줄로 만드는 방법 결정 (REST 식으로는 배열 가공이 안 되므로)
   - 후보 A: 배열을 행으로 펼쳐 Transformer(순차, `LastRow()`)에서 이어 붙이기 (설계안 C·D)
   - 후보 B: Meta 응답 JSON 문자열을 JSON 파싱 노드로 펼친 뒤 A와 같이 처리
   - 후보 C: VQL 생성은 파이프라인 Bash로 (`veeva_vql_test.sh` 1~3단계)

**주의**

- `sid`, `raw_json`에는 세션 값이 들어 있음 → 확인용 열은 확인 후 지우기
- 시험용 비밀번호는 body에 직접 넣었음 → 정리 단계에서 암호화 파라미터로 교체
