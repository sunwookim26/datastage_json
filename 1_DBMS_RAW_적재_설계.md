# DBMS 원천 RAW 적재 설계

원천 DB의 테이블을 메타 테이블 기준으로 하나씩 읽어 Iceberg RAW 테이블에 적재합니다. DataStage Job은 원천 DB 종류마다 하나씩 범용으로 만들고, 어떤 테이블을 읽을지는 파이프라인이 파라미터로 넘깁니다.

## 1. 전체 구조

```mermaid
flowchart TB
    subgraph PL["Pipeline (원천 시스템 1개)"]
        direction TB
        P1["기준값 생성<br/>base_dt, 적재시각 (KST)"]
        P2["메타 조회<br/>사용 대상 테이블 목록"]
        P1 --> P2

        subgraph LOOP["Loop: 테이블마다 (순차)"]
            direction TB
            L1["테이블 정보 조회<br/>원천명, 컬럼 목록, 조건, 대상명"]
            L2["Job A 실행<br/>같은 base_dt 삭제"]
            L3["Job B 실행<br/>원천 → RAW 적재"]
            L4["성공 기록"]
            F1["실패 기록<br/>fail_log"]
            L1 --> L2 --> L3 --> L4
            L1 -. 실패 .-> F1
            L2 -. 실패 .-> F1
            L3 -. 실패 .-> F1
        end

        P2 --> L1
    end

    subgraph JA["Job A: raw_delete_base_dt"]
        direction LR
        A1["Row Generator<br/>1행 생성"] --> A2["watsonx.data Presto<br/>DELETE base_dt"]
    end

    subgraph JB["Job B: raw_load_generic (DB 종류마다 1개)"]
        direction LR
        B1["원천 커넥터<br/>SELECT, RCP"] --> B2["Transformer<br/>관리 컬럼 4개"] --> B3["watsonx.data Presto<br/>Ingest + Append"]
    end

    L2 -.-> JA
    L3 -.-> JB
    B3 --> T[("Iceberg RAW 테이블")]
    A2 --> T
```

읽는 순서:

1. 파이프라인이 기준일자와 적재시각을 만들고, 메타 테이블에서 이번에 읽을 테이블 목록을 가져옵니다.
2. 목록을 Loop로 돌면서 테이블마다 정보를 조회하고, Job A(삭제) → Job B(적재) 순서로 실행합니다.
3. 어느 단계든 실패하면 실패 기록을 남기고 다음 테이블로 넘어갑니다.

## 2. 구성 요소 목록

| 구분 | 이름 | 종류 | 개수 |
|---|---|---|---|
| Pipeline | 원천 시스템별 파이프라인 | Orchestration Pipeline | 원천 시스템마다 1개 |
| Job A | raw_delete_base_dt | DataStage Job | 전체 1개 |
| Job B | raw_load_generic | DataStage Job | 원천 DB 종류마다 1개 (Db2용, MS SQL용, Oracle용) |
| 메타 테이블 | 테이블 메타 | Iceberg 테이블 | 1개 |
| 실패 기록 | fail_log | Iceberg 테이블 | 1개 |

Job B를 DB 종류마다 따로 두는 이유는 원천 커넥터 종류가 Stage에 고정되기 때문입니다. 같은 DB 종류에서 접속 정보만 다른 원천은 같은 Job을 복사해 연결 자산만 바꿉니다.

## 3. Pipeline 노드

### 3.1 기준값 생성

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script (메타 조회 노드에 합쳐도 됨) |
| 하는 일 | 한국 시각으로 `base_dt`(yyyy-mm-dd)와 적재시각(yyyy-mm-dd hh:mm:ss)을 만듭니다. |
| 출력 | `base_dt`, `ld_dtm` |
| 이유 | DataStage와 파이프라인 실행 환경 시계가 UTC라서, Transformer에서 현재 시각 함수를 쓰면 9시간 차이가 납니다. |

### 3.2 메타 조회

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script (curl로 Presto에 SQL 전송) |
| 하는 일 | 메타 테이블에서 해당 원천 시스템의 사용 대상(`use_yn = 'Y'`) 테이블 이름 목록을 가져옵니다. |
| 출력 | 테이블 목록 (List 타입) |
| 주의 | 출력 변수 타입이 List여야 Loop가 받을 수 있습니다. 문자열 출력은 2KB부터 오류가 납니다. |

### 3.3 Loop: 테이블마다

| 항목 | 내용 |
|---|---|
| 노드 종류 | Loop in sequence |
| 하는 일 | 테이블 목록을 하나씩 꺼내 안쪽 노드를 반복합니다. |
| 입력 | 메타 조회 노드의 테이블 목록 |
| 출력 | 현재 항목(테이블 이름), 반복 번호 |
| 순차인 이유 | 운영 DB 부하를 줄이고, 같은 Iceberg 테이블에 동시에 쓰지 않기 위해서입니다. |

### 3.4 테이블 정보 조회

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script |
| 하는 일 | Loop 항목(테이블 이름)으로 메타 테이블과 information_schema를 조회해 Job B에 넘길 값을 만듭니다. |
| 확인하는 것 | 대상 DDL이 있는지, 메타에 같은 테이블이 중복되지 않았는지, 컬럼 목록이 파라미터 한도(2KB)를 넘지 않는지 |
| 출력 | 원천 테이블명, 컬럼 목록, WHERE 조건, 대상 스키마, 대상 테이블명 |
| 컬럼 목록 | RAW DDL의 컬럼 순서대로 만듭니다. 관리 컬럼 4개는 빼고 원천 컬럼만 넣습니다. |

### 3.5 Job A 실행 (삭제)

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run DataStage job |
| 하는 일 | 대상 테이블에서 같은 `base_dt`를 지웁니다. 같은 날 다시 돌려도 중복이 생기지 않습니다. |
| 넘기는 값 | 대상 스키마, 대상 테이블명, `base_dt` |
| 덤으로 하는 일 | 대상 테이블이 없으면 여기서 실패하므로, 대상 존재 확인을 겸합니다. |

### 3.6 Job B 실행 (적재)

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run DataStage job |
| 하는 일 | 원천 테이블을 읽어 RAW 테이블에 붙입니다. |
| 넘기는 값 | 원천 테이블명, 컬럼 목록, WHERE 조건, 대상 스키마, 대상 테이블명, 원천 시스템 코드, `base_dt`, 적재시각 |
| 실행 조건 | Job A가 성공했을 때만 (링크 조건) |

### 3.7 성공 기록 / 실패 기록

| 항목 | 내용 |
|---|---|
| 노드 종류 | Run Bash script |
| 하는 일 | 실패 기록은 `fail_log`에 기준일자, 원천 시스템, 테이블, 실패 단계, 오류 메시지, Job 실행 ID, 시각을 넣습니다. |
| 연결 방법 | 앞 노드에서 나가는 링크에 조건을 겁니다. 성공(완료, 경고 있는 완료)은 다음 단계로, 실패(오류 있는 완료, Failed)는 실패 기록으로 갑니다. |
| 오류 정책 | 테이블 정보 조회, Job A, Job B 노드의 오류 정책을 "Continue pipeline on error"로 바꿉니다. 기본값(Fail)이면 테이블 1개가 실패할 때 파이프라인 전체가 멈춥니다. |

## 4. DataStage Job

### 4.1 Job A: raw_delete_base_dt

```mermaid
flowchart LR
    A1["Row Generator<br/>1행"] --> A2["watsonx.data Presto<br/>Static statement: DELETE"]
```

| Stage | 하는 일 |
|---|---|
| Row Generator | 1행만 만들어 다음 Stage를 한 번 실행시킵니다. |
| watsonx.data Presto | 파라미터로 받은 대상 테이블에서 `base_dt`가 같은 행을 지웁니다. 데이터는 쓰지 않고 SQL만 실행합니다. |

### 4.2 Job B: raw_load_generic

```mermaid
flowchart LR
    B1["원천 커넥터<br/>SELECT 컬럼목록 FROM 원천테이블 WHERE 조건"] -->|RCP| B2["Transformer<br/>관리 컬럼 4개 추가"] -->|RCP| B3["watsonx.data Presto<br/>Ingest + Append"]
```

| Stage | 하는 일 |
|---|---|
| 원천 커넥터 | DB 종류에 맞는 "for DataStage" 커넥터로 원천을 읽습니다. SQL은 직접 쓰고, 테이블명·컬럼 목록·조건은 파라미터로 받습니다. 컬럼 정의 없이 RCP로 넘깁니다. |
| Transformer | 관리 컬럼 4개를 만듭니다. `btch_id`는 Job 실행 ID, `base_dt`와 `ld_dtm`은 파이프라인에서 받은 값을 날짜/시각으로 변환, `src_sys_cd`는 파라미터 값. 원천 컬럼은 RCP로 그대로 통과합니다. |
| watsonx.data Presto | Ingest 모드로 Iceberg 파일을 직접 쓰고, Append로 기존 테이블에 붙입니다. 대상 테이블은 파라미터로 받습니다. |

Job 파라미터 (모두 String):

| 파라미터 | 쓰는 곳 |
|---|---|
| 원천 테이블명, 컬럼 목록, WHERE 조건 | 원천 커넥터 SQL |
| 대상 스키마, 대상 테이블명 | Presto Stage |
| 원천 시스템 코드, 기준일자, 적재시각 | Transformer |

## 5. 설계에서 정한 것

| 주제 | 결정 | 이유 |
|---|---|---|
| 테이블 생성 | DDL을 미리 만들고 Job은 Append만 | Append는 테이블이 없으면 새로 만들어 버립니다. 이름을 잘못 넘기면 오류 대신 엉뚱한 테이블이 생깁니다. |
| 쓰지 않는 Table action | Replace, Truncate, Create, Merge | Replace는 스키마가 바뀌고, Truncate는 다른 날짜까지 지우고, Create는 테이블이 있으면 실패하고, Merge는 키가 필요합니다. |
| 컬럼 매핑 | RAW DDL 순서대로 컬럼 목록을 만들어 SELECT | Ingest는 컬럼을 위치로 붙입니다. 관리 컬럼이 맨 앞이고, Transformer에서 만든 컬럼이 RCP 컬럼보다 앞에 나옵니다. |
| 재실행 | 같은 `base_dt` 삭제 후 다시 적재 | 삭제와 적재 사이에는 그 날짜가 비어 보입니다. 적재가 실패하면 Job A부터 다시 돌립니다. |
| 전체/증분 | Flow는 같고 WHERE 조건만 다름 | 전체는 `1=1`, 증분은 변경일시 구간. DB 커넥터에는 CDC 모드가 없습니다. |
| 파라미터 한도 | 값 하나당 2KB | SELECT 전체가 아니라 컬럼 목록과 WHERE만 넘깁니다. 컬럼이 아주 많은 테이블은 따로 처리합니다. |

## 6. 따로 처리할 테이블

| 조건 | 처리 |
|---|---|
| LOB 컬럼이 있는 테이블 (Db2) | 원천 커넥터의 Array size를 1로 둔 Job을 따로 씁니다. 아니면 실행 시 오류가 납니다. |
| RCP 경고가 많은 테이블 | Job의 경고 한도를 "제한 없음"으로 둡니다. 컬럼마다 경고가 나서 기본 한도(100)에 걸리면 Job이 멈춥니다. Flow 설정을 바꾼 뒤에는 Job을 다시 만들어야 반영됩니다. |
| 컬럼 목록이 2KB를 넘는 테이블 | 원천 View를 만들거나 별도 Job으로 뺍니다. |

## 7. 실제 구성과 다른 점

현재 구성은 Job A를 따로 두지 않고, Job B의 Presto Stage "이전 SQL"에 `DELETE ... WHERE base_dt = DATE '#base_dt#'`를 넣어 Job 하나로 처리합니다. 실환경에서 Ingest 모드와 함께 동작하는 것을 확인했습니다. 노드 수가 줄어드는 대신, 삭제와 적재의 실패 단계를 노드 상태로 구분할 수 없습니다.
