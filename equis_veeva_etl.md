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
