# datastage_json

IBM DataStage(NextGen) 플로우와 Orchestration Pipeline 의 **JSON 정의 + 운영 스크립트 + 제어 테이블**을 관리하는 저장소입니다.
화면에서 노드를 하나씩 놓지 않고, **적재 대상은 제어 테이블로, 처리 로직은 파라미터로 재사용하는 범용 플로우로** 관리하는 구조의 샘플을 담고 있습니다.

> ⚠️ **public 저장소입니다.** 접속 정보(호스트, 계정, 비밀번호, API key), 고객사명, 실제 데이터는 올리지 마세요.
> export 는 `--no-secrets` 로 하고, 커밋 전에 `python tools/check_json.py` 를 실행하세요.

---

## 목차

1. [먼저 읽기: 샘플의 검증 범위](#1-먼저-읽기-샘플의-검증-범위)
2. [폴더 구조](#2-폴더-구조)
3. [전체 구조와 관리 원칙](#3-전체-구조와-관리-원칙)
4. [샘플 ① RAW - DBMS 테이블 루프](#4-샘플--raw---dbms-테이블-루프)
5. [샘플 ② RAW - Veeva Vault API 반복 호출](#5-샘플--raw---veeva-vault-api-반복-호출)
6. [샘플 ③ BRONZE - raw 2개 조인](#6-샘플--bronze---raw-2개-조인)
7. [샘플 ④ 일 배치 마스터](#7-샘플--일-배치-마스터)
8. [제어 테이블과 테이블 추가 절차](#8-제어-테이블과-테이블-추가-절차)
9. [파라미터 셋](#9-파라미터-셋)
10. [운영: 재처리·실패 확인·제외](#10-운영-재처리실패-확인제외)
11. [실제 환경에 올리는 방법](#11-실제-환경에-올리는-방법)
12. [도구와 테스트](#12-도구와-테스트)
13. [이름 규칙 / 커밋 체크리스트](#13-이름-규칙--커밋-체크리스트)

---

## 1. 먼저 읽기: 샘플의 검증 범위

샘플 JSON 은 **설계를 그대로 담은 청사진**입니다. 구조(노드·링크·스키마·파라미터·배치 좌표)는 검증했지만,
DataStage 전용 식별자 일부는 실제 export 파일을 봐야 확정할 수 있습니다.

| 구분 | 상태 | 근거 |
|---|---|---|
| JSON 뼈대 (`pipeline-flow v3`) | ✅ 검증 | IBM/Elyra 공개 스키마로 검사 (`tools/validate_flow.py`) |
| 노드·포트·링크·스키마 참조 무결성 | ✅ 검증 | 검증기 + 일부러 망가뜨린 JSON 을 잡아내는지 테스트 |
| `#파라미터#`, `#PS.파라미터#` 문법 | ✅ 문서 확인 | watsonx.data integration SDK 문서의 표기 |
| Bash 노드 스크립트 (`scripts/dsops.py`) | ✅ 실행 검증 | 가짜 Presto/Vault/Object Storage 서버로 HTTP 호출까지 테스트, AWS SigV4 공개 예제와 서명 일치 |
| 파이프라인 노드 `run-bash-script` | ✅ 문서 확인 | SDK 문서의 component_id |
| `split()`, `vars.<이름>` | ✅ 문서 확인 | Expression Builder / SDK 문서 |
| 커넥터·스테이지 `op` 값, 커넥터 속성 키 | ⚠️ 확인 필요 | export 파일과 비교 (`tools/build_samples.py` 상단 한 곳만 고치면 됨) |
| 파이프라인 노드 op(루프 등), `tasks.<노드>.results...`, 파라미터 셋 참조식 | ⚠️ 확인 필요 | 위와 동일 |
| Bash 노드 런타임의 `python3` | ⚠️ 확인 필요 | 없으면 [11장](#11-실제-환경에-올리는-방법) 대안 참고 |

**그래서 권장 흐름은**: 화면에서 대표 플로우를 1개 만들어 export → 다른 부분만 `build_samples.py` 상단에서 고침 → 다시 생성 → import 입니다 ([11장](#11-실제-환경에-올리는-방법)).

---

## 2. 폴더 구조

```
datastage_json/
├── datastage/                       # DataStage 플로우 JSON (ETL)
│   ├── raw/
│   │   ├── DS_RAW_ORA_GENERIC.json      ① DBMS 범용: 테이블 1개 → Iceberg raw
│   │   └── DS_RAW_VEEVA_GENERIC.json    ② Veeva 범용: Object Storage CSV → Iceberg raw
│   ├── bronze/
│   │   └── DS_BRZ_SALES_ORDER.json      ③ raw 주문 + raw 고객 조인 → bronze
│   └── silver/
├── orchestration/                   # Orchestration Pipeline JSON (실행 순서·루프·조건)
│   ├── PL_DAILY_RAW_ORA_SALES.json      ① 제어 테이블 → 테이블 루프(병렬) → 적재
│   ├── PL_DAILY_RAW_VEEVA.json          ② Vault 객체 루프(순차) → API 반복 호출 → 적재
│   └── PL_DAILY_MASTER.json             ④ RAW 병렬 → BRONZE
├── parameter_sets/                  # 파라미터 셋 (비밀값은 빈 값)
│   ├── PS_ICEBERG.json  PS_PRESTO.json  PS_COS.json  PS_VEEVA.json
├── control/                         # 제어/로그 테이블 DDL (Iceberg, Presto 로 실행)
│   ├── ctl_ingest_target.sql            적재 대상 목록 + 테이블별 Iceberg DDL
│   └── ctl_ingest_log.sql               실행 결과 로그
├── ddl/
│   └── bronze/sales_order.sql           bronze 타겟 DDL
├── scripts/
│   └── dsops.py                     # Bash 노드에서 실행하는 운영 스크립트 (표준 라이브러리만)
├── templates/                       # 실제 환경에서 export 한 대표 플로우/파이프라인 (비교 기준)
├── tools/
│   ├── build_samples.py             # 샘플 JSON 생성기 (환경별 식별자는 상단 한 곳에)
│   ├── validate_flow.py             # 스키마 + 참조 무결성 + bash 문법 검사
│   ├── check_json.py                # 문법 + 비밀값 포함 여부 검사
│   └── schemas/                     # pipeline-flow v3 공식 스키마 (Apache-2.0)
└── tests/                           # python -m unittest discover -s tests
```

---

## 3. 전체 구조와 관리 원칙

```mermaid
flowchart LR
    subgraph SRC["원천"]
        ORA[("Oracle / MS SQL / Db2")]
        VV["Veeva Vault API"]
    end
    subgraph META["iceberg_data.meta"]
        CTL[("ctl_ingest_target<br/>대상 목록 + DDL")]
        LOG[("ctl_ingest_log")]
    end
    COS[("Object Storage<br/>landing/veeva/*.csv")]
    subgraph LAKE["watsonx.data Iceberg"]
        RAW[("raw")]
        BRZ[("bronze")]
        SLV[("silver")]
    end
    CTL -. 대상/DDL .-> P1["PL_DAILY_RAW_ORA_SALES"]
    CTL -. 대상/DDL .-> P2["PL_DAILY_RAW_VEEVA"]
    ORA --> P1 --> RAW
    VV --> P2 --> COS --> RAW
    RAW --> P3["DS_BRZ_SALES_ORDER"] --> BRZ --> SLV
    P1 & P2 -. 결과 .-> LOG
```

### 관리 원칙

| 원칙 | 방법 | 효과 |
|---|---|---|
| **대상 목록은 데이터로** | 적재 대상은 `meta.ctl_ingest_target` 행으로 관리 | 테이블 추가/제외에 JSON 수정·재배포 불필요 |
| **플로우는 원천 종류별 1개** | `DS_RAW_ORA_GENERIC` 하나를 `#SRC_TABLE#` 등 파라미터로 재사용 (컬럼은 RCP 로 전파) | 테이블 100개여도 플로우 1개 |
| **타입은 DDL 이 정한다** | `type_converting` 으로 만든 Iceberg DDL 을 제어 테이블에 저장 → 적재 전 `CREATE TABLE IF NOT EXISTS` | 커넥터가 타입을 추측하지 않음, 타입 변경 이력이 데이터로 남음 |
| **재실행해도 안전** | raw: 적재 전 같은 `_load_dt` 파티션 삭제 / bronze: 키 기준 MERGE | 실패 후 그냥 다시 돌리면 됨 |
| **증분 기준은 타겟에서** | `max(증분 컬럼)` 을 타겟 Iceberg 에서 계산 | 별도 워터마크 테이블 관리 불필요 |
| **실패는 테이블 단위로 격리** | 루프 안 노드는 `continue_on_error`, 결과는 로그 테이블, 마지막에 `CHECK_RUN` 이 실패 판정 | 한 테이블 오류가 나머지를 막지 않음 |
| **의존 관계는 마스터에서만** | 하위 파이프라인은 단독 실행 가능, 순서는 `PL_DAILY_MASTER` 에서 | 부분 재처리가 쉬움 |
| **API 호출과 적재 분리** | Vault 호출 결과를 CSV 로 남기고 DataStage 는 파일만 적재 | API 재호출 없이 재적재 가능 |

### raw 테이블 공통 감사 컬럼

| 컬럼 | 타입 | 내용 |
|---|---|---|
| `_load_dt` | date | 적재 기준일 (**파티션**) |
| `_load_ts` | timestamp | 적재 시각 |
| `_src_system` | varchar | 원천 시스템 코드 |

---

## 4. 샘플 ① RAW - DBMS 테이블 루프

**파일**: `orchestration/PL_DAILY_RAW_ORA_SALES.json`, `datastage/raw/DS_RAW_ORA_GENERIC.json`

```mermaid
flowchart LR
    A["INIT_LOAD_DT<br/>기준일·실행ID"] --> B["SET_VARS"] --> C["LIST_TARGETS<br/>제어 테이블 조회"]
    C --> L
    subgraph L["LOOP_TABLES · 병렬 4"]
        direction LR
        P["PREPARE_TARGET<br/>① DDL 보장<br/>② 파티션 삭제<br/>③ 증분 WHERE"] -->|성공| J["RUN_DS_RAW<br/>DS_RAW_ORA_GENERIC"]
        P -->|실패| W["WAIT_ANY"]
        J --> W --> G["LOG_RESULT"]
    end
    L --> K["CHECK_RUN<br/>FAIL 있으면 실패"]
```

### 파이프라인 노드

| 노드 | 종류 | 하는 일 | 출력 |
|---|---|---|---|
| `INIT_LOAD_DT` | Bash | `LOAD_DT_PARAM` 이 비면 오늘(KST), 형식 검사, 실행 ID 생성 | `2026-12-11\|RAW_ORA_SALES-...` |
| `SET_VARS` | 사용자 변수 | 위 출력을 `split('\|')` 로 `LOAD_DT`, `RUN_ID` 에 저장 | |
| `LIST_TARGETS` | Bash | `src_system='ORA_SALES' AND use_yn='Y'` 대상 조회 | `항목;항목;...` |
| `LOOP_TABLES` | 루프(병렬 4) | 항목마다 아래 본문 실행 | |
| `PREPARE_TARGET` | Bash | ① 제어 테이블의 `iceberg_ddl` 실행 ② `DELETE ... WHERE _load_dt = 기준일` ③ 증분 조건 계산 | `UPD_DTM > TO_TIMESTAMP(...)` 또는 `1=1` |
| `RUN_DS_RAW` | DataStage Job | 항목 필드를 Job 파라미터로 넘겨 범용 플로우 실행 | |
| `WAIT_ANY` → `LOG_RESULT` | 대기 → Bash | 성공/실패 어느 경로든 로그 1행 기록 | |
| `CHECK_RUN` | Bash | 이번 `RUN_ID` 에 FAIL 이 있으면 exit 1 | |

**루프 항목 형식** (필드 구분 `|`, 항목 구분 `;`)

```
ctl_id | src_kind | src_dbms | src_schema | src_object | tgt_schema | tgt_table | load_type | incr_column
ORA_SALES.SALES.TB_ORDER|DBMS|oracle|SALES|TB_ORDER|raw|ora_sales__tb_order|INCR|UPD_DTM
```

Job 파라미터는 항목을 나눠서 전달합니다. 예) `SRC_TABLE = item.split('|')[4]`

### DataStage 플로우 `DS_RAW_ORA_GENERIC`

```mermaid
flowchart LR
    S["SRC_ORACLE<br/>SELECT * FROM #SRC_SCHEMA#.#SRC_TABLE#<br/>WHERE #WHERE_COND#"] -->|Lnk_Src · RCP| X["XFM_ADD_AUDIT<br/>+ _load_dt, _load_ts, _src_system"] -->|Lnk_Tgt · RCP| T["TGT_ICEBERG_RAW<br/>insert / append"]
```

| 파라미터 | 예 | 설명 |
|---|---|---|
| `SRC_SCHEMA`, `SRC_TABLE` | `SALES`, `TB_ORDER` | 원천 |
| `WHERE_COND` | `UPD_DTM > TO_TIMESTAMP(...)` | prepare 가 계산 (기본 `1=1`) |
| `TGT_SCHEMA`, `TGT_TABLE` | `raw`, `ora_sales__tb_order` | 타겟 |
| `LOAD_DT` | `2026-12-11` | 적재 기준일 |
| `SRC_SYSTEM` | `ORA_SALES` | 감사 컬럼 값 |
| `#PS_ICEBERG.CATALOG#` | `iceberg_data` | 파라미터 셋 |

- **RCP(Runtime Column Propagation)**: 원천 컬럼을 링크에 정의하지 않고 실행 시점에 그대로 전달합니다. 그래서 테이블마다 플로우를 만들 필요가 없습니다.
- 타겟 테이블은 prepare 가 **미리 만들어 두므로** 플로우는 append 만 합니다. 컬럼 이름은 Presto 가 소문자로 다루고, 원천은 대문자인 경우가 많으므로 첫 적재에서 매핑을 꼭 확인하세요.
- MS SQL / Db2 원천은 `SRC` 노드만 바꾼 `DS_RAW_MSS_GENERIC`, `DS_RAW_DB2_GENERIC` 을 따로 둡니다. 증분 조건 리터럴은 `dsops.py` 가 원천별로 만들어 줍니다 (Oracle `TO_TIMESTAMP`, MS SQL `CONVERT(DATETIME2 ...)`, Db2 `TIMESTAMP(...)`).

---

## 5. 샘플 ② RAW - Veeva Vault API 반복 호출

**파일**: `orchestration/PL_DAILY_RAW_VEEVA.json`, `datastage/raw/DS_RAW_VEEVA_GENERIC.json`

DBMS 와 달리 API 는 **인증 → 조회 → 다음 페이지 → 다음 페이지 …** 로 여러 번 호출해야 하고, 호출 한도와 일시 오류도 다뤄야 합니다.
이 부분은 Bash 노드(`dsops.py veeva-extract`)가 맡고, 결과를 Object Storage 에 CSV 로 남긴 뒤 DataStage 는 **파일 적재만** 합니다.

```mermaid
flowchart LR
    C["LIST_TARGETS<br/>Vault 객체 목록"] --> L
    subgraph L["LOOP_OBJECTS · 순차"]
        direction LR
        P["PREPARE_TARGET<br/>DDL 보장·파티션 삭제<br/>증분 기준 시각"] -->|성공| E["EXTRACT_VAULT<br/>API 반복 호출 → CSV"]
        E -->|성공| J["RUN_DS_RAW<br/>DS_RAW_VEEVA_GENERIC"]
        P & E -->|실패| W["WAIT_ANY"]
        J --> W --> G["LOG_RESULT"]
    end
    L --> K["CHECK_RUN"]
```

### `EXTRACT_VAULT` 안에서 일어나는 호출

```mermaid
sequenceDiagram
    participant B as Bash 노드 (dsops)
    participant V as Veeva Vault
    participant S as Object Storage
    B->>V: POST /api/{ver}/auth (username, password)
    V-->>B: sessionId
    B->>V: POST /api/{ver}/query  q=SELECT ... FROM product__v WHERE modified_date__v > '...' ORDER BY ...
    V-->>B: data (1페이지) + responseDetails.next_page
    loop next_page 가 없을 때까지
        B->>V: POST {next_page}
        V-->>B: data (다음 페이지)
        Note over B,V: 429/5xx → Retry-After 또는 지수 백오프로 재시도<br/>X-VaultAPI-BurstLimitRemaining 이 작으면 대기
    end
    B->>S: PUT landing/veeva/product__v/_load_dt=2026-12-11/product__v.csv (SigV4)
    B-->>B: stdout = 객체 키 → 다음 노드의 FILE_KEY
```

| 항목 | 처리 |
|---|---|
| 필드 목록 | VQL 은 `SELECT *` 대신 필드를 나열 → 제어 테이블 `src_columns` |
| 증분 | 타겟의 `max(modified_date__v)` 이후만 조회, 비어 있으면 전체 |
| 페이지 | 응답의 `next_page` URL 을 POST 로 계속 호출 (Vault 권장 방식) |
| 재시도 | HTTP 429·5xx·연결 오류 → 최대 4회, `Retry-After` 우선 |
| 호출 한도 | 응답 헤더 `X-VaultAPI-BurstLimitRemaining` 이 20 미만이면 30초 대기, 객체 루프는 **순차** |
| 호출 추적 | `X-VaultAPI-ClientID` 헤더 (`PS_VEEVA.CLIENT_ID`) |
| 값 형식 | raw 는 Vault 값을 **문자열 그대로** 저장, 다중값(list)은 JSON 문자열. 타입 변환은 bronze 에서 |

**대량 전체 적재**가 필요하면 VQL 대신 Vault **Direct Data API**(Full 파일 1일 1회, Incremental 파일 15분 간격)를 쓰는 편이 훨씬 빠릅니다.
이 경우 `EXTRACT_VAULT` 노드만 "파일 목록 조회 → 다운로드 → Object Storage 업로드"로 바꾸면 되고, 나머지 구조는 그대로입니다.
DataStage 환경에 Veeva 전용 커넥터가 제공되는지도 확인해 보세요. 있으면 extract 노드를 그 커넥터로 대체할 수 있습니다.

### DataStage 플로우 `DS_RAW_VEEVA_GENERIC`

```mermaid
flowchart LR
    S["SRC_COS_CSV<br/>#PS_COS.BUCKET# / #FILE_KEY#<br/>헤더 있음 · RCP"] --> X["XFM_ADD_AUDIT"] --> T["TGT_ICEBERG_RAW<br/>insert / append"]
```

---

## 6. 샘플 ③ BRONZE - raw 2개 조인

**파일**: `datastage/bronze/DS_BRZ_SALES_ORDER.json`, 타겟 DDL `ddl/bronze/sales_order.sql`

```mermaid
flowchart LR
    O["SRC_RAW_ORDER<br/>raw.ora_sales__tb_order<br/>_load_dt = #LOAD_DT#"] -->|Lnk_Order · hash cust_id| J["JOIN_ORDER_CUST<br/>left outer · key cust_id"]
    C["SRC_RAW_CUSTOMER<br/>raw.ora_sales__tb_customer<br/>기준일 이전 최신 스냅샷"] -->|Lnk_Cust · hash cust_id| J
    J -->|Lnk_Join| X["XFM_STANDARDIZE"]
    X -->|Lnk_Brz · order_id 있음| T["TGT_BRONZE_SALES_ORDER<br/>MERGE on order_id"]
    X -->|Lnk_Reject · otherwise| R["PEEK_REJECT"]
```

| 단계 | 내용 |
|---|---|
| 주문 소스 | 기준일(`_load_dt = #LOAD_DT#`)에 적재된 주문만 |
| 고객 소스 | FULL 적재 테이블이므로 **기준일 이전 가장 최근 `_load_dt`** 스냅샷. `'Y' AS cust_exists` 상수를 붙여 조인 성공 여부 판별 |
| 조인 | 주문 기준 left outer (고객이 없는 주문도 유지), 양쪽 링크 `cust_id` hash 파티셔닝 + 정렬 |
| 변환 | `Trim`, `Upcase`, NULL 기본값(`order_amt → 0`, `cust_grade → 'UNKNOWN'`), 파생 `order_ym`, `cust_match_yn`, 감사 컬럼 |
| 제약 | `order_id` 가 NULL 인 행은 `Lnk_Reject` → Peek (로그로 확인) |
| 적재 | `order_id` 기준 **MERGE** → 같은 날 재실행해도 중복 없음 |

Transformer 파생식 (출력 컬럼 `app_data.derivation`)

| 컬럼 | 파생식 |
|---|---|
| `order_ym` | `TimestampToString(Lnk_Join.order_dtm, "%yyyy%mm")` |
| `order_amt` | `If IsNull(Lnk_Join.order_amt) Then 0 Else Lnk_Join.order_amt` |
| `cust_grade` | `If IsNull(Lnk_Join.cust_grade) Then 'UNKNOWN' Else Upcase(Lnk_Join.cust_grade)` |
| `cust_match_yn` | `If IsNull(Lnk_Join.cust_exists) Then 'N' Else 'Y'` |
| `_src_load_dt` | `StringToDate('#LOAD_DT#', "%yyyy-%mm-%dd")` |

bronze 출력 컬럼 순서·이름은 `ddl/bronze/sales_order.sql` 과 일치하는지 테스트로 확인합니다.

---

## 7. 샘플 ④ 일 배치 마스터

**파일**: `orchestration/PL_DAILY_MASTER.json`

```mermaid
flowchart LR
    I["INIT_LOAD_DT"] --> V["SET_VARS"]
    V --> A["RUN_PL_RAW_ORA_SALES"]
    V --> B["RUN_PL_RAW_VEEVA"]
    A -->|성공| D["ENSURE_BRONZE_DDL"] --> E["RUN_DS_BRZ_SALES_ORDER"]
```

- 하위 파이프라인에 같은 `LOAD_DT` 를 넘깁니다 (`LOAD_DT_PARAM`).
- bronze.sales_order 는 ORA_SALES 원천에만 의존하므로 **VEEVA 실패와 무관하게** 진행합니다. 의존 관계는 이렇게 마스터에서만 표현합니다.
- `ENSURE_BRONZE_DDL` 은 `ddl/bronze/sales_order.sql` 의 문장을 순서대로 실행합니다 (생성기가 자동으로 넣음).

---

## 8. 제어 테이블과 테이블 추가 절차

`control/ctl_ingest_target.sql` (Presto 로 한 번 실행)

| 컬럼 | 예 | 설명 |
|---|---|---|
| `ctl_id` | `ORA_SALES.SALES.TB_ORDER` | `{src_system}.{src_schema}.{src_object}` |
| `src_system` | `ORA_SALES` | 파이프라인 단위 |
| `src_kind` | `DBMS` / `API` | |
| `src_dbms` | `oracle` | 증분 조건 리터럴 형식 |
| `src_schema`, `src_object` | `SALES`, `TB_ORDER` | |
| `src_columns` | `id, name__v, ...` | API 전용 (VQL 필드) |
| `tgt_schema`, `tgt_table` | `raw`, `ora_sales__tb_order` | 규칙 `{src_system}__{원천 테이블}` 소문자 |
| `load_type`, `incr_column` | `INCR`, `UPD_DTM` | FULL 이면 증분 컬럼 없음 |
| `extract_where` | `ORDER_STAT <> 'X'` | 추가 추출 조건 (선택) |
| `iceberg_ddl` | `CREATE TABLE IF NOT EXISTS ...` | **반드시 IF NOT EXISTS** (dsops 가 검사) |
| `load_order`, `use_yn` | `10`, `Y` | |

### 테이블 1개 추가하기

1. 원천 메타(엑셀)를 **type_converting** 으로 변환해 Iceberg DDL 을 만든다.
2. DDL 에 감사 컬럼 3개와 `partitioning = ARRAY['_load_dt']` 를 붙인다.
3. 제어 테이블에 1행 INSERT (`use_yn = 'Y'`).
4. 끝. 다음 실행부터 루프에 포함됩니다. **JSON 수정·재배포는 없습니다.**

> 컬럼 추가 같은 스키마 변경은 `iceberg_ddl` 만 바꿔서는 반영되지 않습니다 (`IF NOT EXISTS`).
> `ALTER TABLE ... ADD COLUMN` 을 따로 실행하고 `iceberg_ddl` 도 같이 갱신하세요.

---

## 9. 파라미터 셋

| 파라미터 셋 | 내용 | 비밀값 |
|---|---|---|
| `PS_ICEBERG` | `CATALOG`, `RAW_SCHEMA`, `BRZ_SCHEMA`, `SLV_SCHEMA`, `META_SCHEMA` (값 세트 DEV/PRD) | 없음 |
| `PS_PRESTO` | Bash 노드가 쓰는 Presto REST `URL`, `USER` | `PASSWORD` |
| `PS_COS` | `ENDPOINT`, `REGION`, `BUCKET`, `LANDING_PREFIX` | `ACCESS_KEY_ID`, `SECRET_ACCESS_KEY` (HMAC) |
| `PS_VEEVA` | `VAULT_DNS`, `API_VERSION`, `USER`, `CLIENT_ID` | `PASSWORD` |

비밀값은 JSON 에서 **빈 값**이고, 화면에서 암호화 파라미터로 입력합니다.
DataStage 플로우는 `#PS_ICEBERG.CATALOG#`, 파이프라인 Bash 노드는 환경 변수로 받아 씁니다.

---

## 10. 운영: 재처리·실패 확인·제외

| 상황 | 방법 |
|---|---|
| 특정 일자 재처리 | 파이프라인을 `LOAD_DT_PARAM=2026-12-10` 으로 실행 (해당 파티션 삭제 후 다시 적재) |
| 특정 테이블만 재처리 | 다른 테이블을 잠시 `use_yn='N'` 으로 바꾸고 실행, 또는 원천 시스템별 파이프라인만 실행 |
| 테이블 제외 | `UPDATE ... SET use_yn = 'N'` |
| 증분 처음부터 | 타겟 테이블을 비우면 다음 실행에서 전체 적재 |
| 오늘 실패 테이블 | `SELECT ctl_id, message FROM iceberg_data.meta.ctl_ingest_log WHERE _load_dt = current_date AND status = 'FAIL'` |
| Bash 노드 디버깅 | 진행 로그는 모두 **stderr**(`[dsops HH:MM:SS] ...`), stdout 은 다음 노드가 쓰는 값만 |

---

## 11. 실제 환경에 올리는 방법

### 11-1. 식별자 맞추기 (처음 한 번)

1. 화면에서 대표 플로우를 1개 만든다: **Oracle 커넥터 → Transformer → watsonx.data Presto 커넥터**, 로컬 파라미터 1개, 파라미터 셋 1개 연결.
2. 비슷하게 대표 파이프라인을 1개 만든다: **Bash → 사용자 변수 → 루프(목록) → 안에 DataStage Job + Bash**.
3. `--no-secrets` 로 export 해서 `templates/` 에 둔다.
4. 샘플과 비교해서 다른 부분을 `tools/build_samples.py` 상단 **"환경별 확인 구역"** 에서 고친다.
   - `DS_OP` (커넥터/스테이지 op), 커넥터 속성 키 이름 (`select_statement`, `write_mode`, ...)
   - `PIPE_OP` (루프·Job 노드 op), `P_OUT` / `P_STATUS` / `P_PS` (파이프라인 식 문법)
   - `DS_JOB_NAME`, `CONN` (커넥션 자산 이름)
5. `python tools/build_samples.py && python tools/validate_flow.py` 로 다시 생성·검사.
6. ZIP 으로 묶어 화면 import 또는 `cpdctl dsjob` 으로 올린다.

### 11-2. Bash 노드에 python3 가 없다면

`dsops.py` 는 표준 라이브러리만 쓰지만 `python3` 실행 파일은 필요합니다. 먼저 Bash 노드에서 `python3 --version` 을 확인하세요. 없으면:

- 프로젝트의 **Python 스크립트 Job**(또는 노트북 Job)으로 `dsops.py` 를 실행하고, 파이프라인에서는 그 Job 을 호출
- 또는 같은 로직을 `curl` 기반 셸 스크립트로 옮기기 (Presto REST·Vault API 모두 HTTP 라 가능)

### 11-3. 그 외 확인할 것

- Bash 노드에서 Presto·Vault·Object Storage 로 **네트워크가 열려 있는지**
- 사설 인증서면 CA 등록 (테스트 목적으로만 `DSOPS_INSECURE_SSL=1`)
- Presto C++ 엔진은 일부 `TIME`/`TIMESTAMP` 쓰기에 제약이 있다는 문서가 있으므로 엔진 종류 확인
- RCP 로 넘어온 원천 컬럼 이름(대문자)과 Iceberg 컬럼(소문자) 매핑을 첫 적재에서 확인

---

## 12. 도구와 테스트

```bash
python tools/build_samples.py            # 샘플 JSON 다시 생성 (scripts/dsops.py 수정 후에도 실행)
python tools/build_samples.py --check    # 커밋된 JSON 이 최신인지
python tools/validate_flow.py            # 공식 스키마 + 참조 무결성 + bash 문법
python tools/check_json.py               # JSON 문법 + 비밀값 검사
python -m unittest discover -s tests -v  # 전체 테스트 (공식 스키마 검사는 pip install jsonschema 필요)
```

테스트가 확인하는 것

- 가짜 Presto 서버: `nextUri` 를 따라가는 조회, 제어 테이블 → 루프 항목, DDL → 파티션 삭제 → 증분 기준 **순서**
- 가짜 Vault 서버: 인증, 429 재시도, `next_page` 페이지 반복, CSV 따옴표/NULL 처리
- 가짜 Object Storage: SigV4 서명 업로드 (AWS 공개 예제 2개와 서명 일치)
- 파이프라인 JSON 안에 들어간 Bash 스크립트를 **그대로 꺼내 실행**
- 검증기가 깨진 링크·미선언 파라미터·없는 노드 참조·스키마 위반·bash 문법 오류를 실제로 잡는지

---

## 13. 이름 규칙 / 커밋 체크리스트

| 대상 | 규칙 | 예 |
|---|---|---|
| ETL 플로우 | `DS_{레이어}_{원천}_{테이블}` (범용은 `GENERIC`) | `DS_RAW_ORA_GENERIC`, `DS_BRZ_SALES_ORDER` |
| 오케스트레이션 | `PL_{주기}_{범위}` | `PL_DAILY_RAW_ORA_SALES`, `PL_DAILY_MASTER` |
| 파라미터 셋 | `PS_{용도}` | `PS_ICEBERG`, `PS_VEEVA` |
| raw 테이블 | `{원천시스템}__{원천 테이블}` 소문자 | `ora_sales__tb_order` |
| 파이프라인 노드 | 대문자 + 밑줄 (식에서 `tasks.<노드 이름>` 으로 참조) | `PREPARE_TARGET` |
| 파일명 | 에셋 이름 + `.json` | |

- 레이어 약어: `RAW`, `BRZ`, `SLV` / 원천 약어: `ORA`, `MSS`, `DB2`, `VVA` 등 팀에서 고정

커밋 전

- [ ] `python tools/build_samples.py --check` (생성기를 쓰는 경우)
- [ ] `python tools/validate_flow.py`
- [ ] `python tools/check_json.py`
- [ ] 접속 정보·비밀번호·API key 없음, 고객사명·실제 서버명 없음

---

`tools/schemas/` 의 스키마 파일은 [elyra-ai/pipeline-schemas](https://github.com/elyra-ai/pipeline-schemas) (Apache License 2.0) 에서 가져왔습니다.
