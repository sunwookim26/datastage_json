# Veeva Vault API RAW 적재 설계

Veeva Vault의 객체(object) 데이터를 REST API(v23.3)의 VQL로 받아 Iceberg RAW 테이블에 적재합니다. DataStage ETL job은 객체와 무관하게 JSON 원문만 받아 임시 테이블에 넣고, 객체마다 다른 컬럼 펼치기는 Presto SQL이 합니다. 그래서 객체가 늘어도 ETL job은 하나로 유지됩니다.

## 1. 전체 구조

```mermaid
flowchart TB
    subgraph PL["Pipeline (Veeva Vault)"]
        direction TB
        P1["Veeva_Auth<br/>로그인 1회, sessionId"]
        P2["MetaTable<br/>대상 객체 목록, base_dt"]
        P1 --> P2

        subgraph LOOP["Loop: 객체마다 (순차)"]
            direction TB
            L1["Session_Check<br/>keep-alive, 끊기면 재로그인"]
            L2["Prepare<br/>필드 메타 비교, VQL 생성"]

            subgraph ETL["ETL job (공용 1개)"]
                direction LR
                E1["REST<br/>VQL 호출, 페이지 반복"] --> E2["watsonx.data Presto<br/>Ingest + Append"]
            end

            L3["Expand<br/>DELETE base_dt 후<br/>INSERT ... SELECT json_extract"]

            L1 --> L2 --> ETL --> L3
            L2 -. 필드 불일치 .-> M1["불일치 기록<br/>DDL은 사람이 변경"]
            L1 -. 실패 .-> F1["fail_log<br/>기록 후 다음 객체"]
            L2 -. 실패 .-> F1
            ETL -. 실패 .-> F1
            L3 -. 실패 .-> F1
        end

        P2 --> L1
    end

    E2 --> TMP[("temp.veeva_json<br/>객체, base_dt, 페이지, 응답 JSON")]
    TMP --> L3
    L3 --> RAW[("RAW 객체 테이블<br/>관리 컬럼 4개 + 필드")]
```

읽는 순서:

1. 파이프라인이 Vault에 한 번 로그인해 sessionId를 받고, 메타 테이블에서 대상 객체 목록을 가져옵니다.
2. 객체마다 세션이 살아 있는지 확인하고, Vault 필드 메타와 RAW DDL을 비교해 VQL을 만듭니다.
3. ETL job이 VQL을 호출해 받은 JSON 페이지를 그대로 임시 테이블에 넣습니다.
4. Expand가 임시 테이블의 JSON을 RAW 컬럼 순서대로 펼쳐 객체 테이블에 넣습니다.
5. 어느 단계든 실패하면 `fail_log`에 남기고 다음 객체로 넘어갑니다.

## 2. 구성 요소 목록

| 구분 | 이름 | 종류 | 개수 |
|---|---|---|---|
| Pipeline | Veeva 파이프라인 | Orchestration Pipeline | 1개 |
| ETL job | veeva_vql_to_json | DataStage Job | 1개 (모든 객체 공용) |
| 메타 테이블 | 객체 메타 | Iceberg 테이블 | 1개 (객체명, 사용 여부, 증분 조건 등) |
| 임시 테이블 | temp.veeva_json | Iceberg 테이블 | 1개 |
| RAW 테이블 | 객체별 RAW 테이블 | Iceberg 테이블 | 객체마다 1개 (DDL 미리 생성) |
| 기록 테이블 | 불일치 기록, fail_log | Iceberg 테이블 | 각 1개 |

## 3. 왜 이렇게 나눴나

| 선택지 | 문제 |
|---|---|
| REST → JSON 파싱 → Presto를 한 Job에 (객체마다 Flow 1개) | JSON 파싱 Stage의 출력 컬럼이 객체마다 달라서 객체 수만큼 Flow가 필요합니다. |
| ETL 안에서 테이블 자동 생성/컬럼 추가 | DDL 선생성 원칙과 충돌하고, 파싱 매핑이 고정이라 새 컬럼은 어차피 NULL로 들어갑니다. |
| **JSON 원문 적재 + Presto로 펼치기 (채택)** | ETL은 하나로 유지되고, 객체마다 다른 부분은 SQL 문자열로만 바뀝니다. |

## 4. Pipeline 노드

### 4.1 Veeva_Auth

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script (curl) |
| 하는 일 | `POST /api/v23.3/auth`로 로그인해 sessionId를 받습니다. |
| 출력 | sessionId |
| 주의 | 로그인 API에는 1분 단위 호출 한도가 따로 있습니다. 객체마다 로그인하지 않고 처음에 한 번만 합니다. 응답 전체를 테이블이나 로그에 남기지 않습니다. |

### 4.2 MetaTable

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script (curl로 Presto에 SQL 전송) |
| 하는 일 | 객체 메타 테이블에서 사용 대상 객체 목록을 가져오고, 한국 시각으로 `base_dt`를 만듭니다. |
| 출력 | 객체 목록 (List 타입), `base_dt` |

### 4.3 Loop: 객체마다

| 항목 | 내용 |
|---|---|
| 노드 종류 | Loop in sequence |
| 하는 일 | 객체 목록을 하나씩 꺼내 안쪽 노드를 반복합니다. |
| 순차인 이유 | Vault API 호출 한도(5분 단위 burst limit)를 넘지 않기 위해서입니다. |

### 4.4 Session_Check

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script |
| 하는 일 | `POST /keep-alive`로 세션을 연장하면서 살아 있는지 확인합니다. 끊겼으면 다시 로그인해 새 sessionId를 사용자 변수에 넣습니다. |
| 출력 | 현재 sessionId |
| 이유 | 세션 유지 시간은 Vault 관리자 설정에 따라 다르고, 객체가 많으면 중간에 끊길 수 있습니다. `GET /objects/users/me`는 확인만 하고 연장하지 않습니다. |

### 4.5 Prepare

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script (curl, jq) |
| 하는 일 | `GET /metadata/vobjects/{객체}`로 활성 필드 목록을 받고, Presto information_schema에서 RAW DDL 컬럼 목록을 받아 비교합니다. |
| VQL | 양쪽에 모두 있는 필드만, RAW DDL 순서대로 넣어 `SELECT ... FROM {객체}`를 만듭니다. 증분이면 메타의 조건으로 WHERE를 붙입니다. |
| 펼치기 SQL | 같은 필드 순서로 Expand에서 쓸 `INSERT ... SELECT json_extract_scalar(...)` 문을 만듭니다. |
| 불일치 | Vault에만 있는 필드, RAW에만 있는 컬럼을 불일치 기록에 남깁니다. DDL 변경은 사람이 따로 합니다. |
| 출력 | VQL, 펼치기 SQL |

### 4.6 ETL job 실행

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run DataStage job |
| 하는 일 | VQL을 호출해 응답 JSON을 페이지 단위로 임시 테이블에 넣습니다. 객체마다 다른 처리는 하지 않습니다. |
| 넘기는 값 | sessionId, VQL, 객체명, `base_dt` |

### 4.7 Expand

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script (curl로 Presto에 SQL 전송) |
| 하는 일 | RAW 객체 테이블에서 같은 `base_dt`를 지운 뒤, 임시 테이블의 해당 객체·`base_dt` 행을 펼쳐 넣습니다. |
| 펼치는 방법 | 페이지 JSON의 `data` 배열을 UNNEST로 한 행씩 나누고, 필드마다 `json_extract_scalar`로 꺼냅니다. 관리 컬럼 4개를 맨 앞에 붙입니다. |
| 타입 | API 값은 모두 문자열(varchar)로 넣습니다. 타입 변환은 다음 단계(BRONZE)에서 합니다. |

### 4.8 불일치 기록 / fail_log

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script |
| 하는 일 | 불일치 기록은 객체, 필드, 어느 쪽에만 있는지를 남깁니다. fail_log는 객체, 실패 단계, 오류 메시지, Job 실행 ID, 시각을 남깁니다. |
| 연결 방법 | 앞 노드의 링크에 상태 조건을 걸고, 각 노드의 오류 정책을 "Continue pipeline on error"로 둡니다. |

## 5. ETL job: veeva_vql_to_json

```mermaid
flowchart LR
    E1["REST<br/>POST /query<br/>Authorization = sessionId<br/>q = VQL"] -->|페이지마다 1행| E2["watsonx.data Presto<br/>Ingest + Append<br/>temp.veeva_json"]
```

| Stage | 하는 일 |
|---|---|
| REST | `POST /api/v23.3/query`에 VQL을 보냅니다. sessionId는 헤더, VQL은 본문으로 파라미터에서 받습니다. 응답의 다음 페이지 주소가 있으면 반복 호출합니다. 출력은 객체명, `base_dt`, 페이지 번호, 응답 JSON 원문입니다. |
| watsonx.data Presto | 페이지 한 개를 한 행으로 임시 테이블에 붙입니다. "이전 SQL"에서 같은 객체·`base_dt`의 이전 행을 먼저 지워, 다시 돌려도 페이지가 두 번 쌓이지 않게 합니다. |

Job 파라미터 (모두 String): sessionId, VQL, 객체명, `base_dt`

## 6. 테이블

| 테이블 | 컬럼 | 용도 |
|---|---|---|
| temp.veeva_json | 객체명, `base_dt`, 페이지 번호, 응답 JSON | VQL 응답 원문 보관. Expand의 입력 |
| RAW 객체 테이블 | 관리 컬럼 4개 + Vault 필드 (모두 varchar) | 최종 RAW |
| 불일치 기록 | `base_dt`, 객체, 필드, 구분 | Vault 필드와 RAW DDL 차이 |
| fail_log | `base_dt`, 원천 시스템, 객체, 실패 단계, 오류 메시지, Job 실행 ID, 시각 | 실패 내역 (DBMS 적재와 공용) |

## 7. API 사용 규칙

| 규칙 | 내용 |
|---|---|
| 로그인 | 파이프라인 시작에 한 번. 로그인 API는 1분 단위 한도가 따로 있습니다. |
| 세션 확인 | 객체마다 keep-alive로 연장 겸 확인. v23.3에는 세션 종료 API가 없습니다. |
| 호출 한도 | 5분 단위 burst limit만 있고 일 한도는 없습니다. 한도에 가까워지면 응답이 지연됩니다. |
| 페이지 | VQL 응답의 다음 페이지 주소는 일정 시간 안에만 유효합니다. 페이지 사이에 오래 쉬지 않습니다. |
| 대상 객체 | `metadata/vobjects` 목록에 있는 객체만 대상입니다. 시스템 객체 중에는 VQL로만 조회되고 vobjects 메타가 없는 것이 있어 제외합니다. |
| 삭제된 레코드 | 삭제된 레코드 ID 조회 API는 30일까지만 남습니다. 증분 적재에서 삭제를 잡으려면 30일 안에 한 번씩 조회합니다. |

## 8. 아직 정할 것

| 항목 | 선택지 |
|---|---|
| Expand 위치 | 지금은 파이프라인 Bash 노드입니다. Presto Stage에 "이후 SQL"이 있으면 ETL 안으로 옮길 수 있지만, 필드가 많은 객체는 펼치기 SQL이 파라미터 한도(2KB)를 넘을 수 있습니다. |
| Prepare 위치 | REST Stage가 입력 링크 값을 요청에 쓸 수 있는 것은 확인했습니다. 메타 조회와 VQL 조립까지 ETL 안에서 하면 Prepare 노드를 줄일 수 있습니다. |
| 페이지 크기 | VQL `PAGESIZE`와 레코드 블록 한도(128KB)를 함께 보고 정합니다. 응답 JSON 한 페이지가 한도를 넘으면 Job이 실패합니다. |
