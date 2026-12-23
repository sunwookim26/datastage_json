# DataStage RAW 적재 설계

원천 시스템의 데이터를 IBM DataStage(Cloud Pak for Data)로 읽어 watsonx.data의 Iceberg RAW 테이블에 적재하는 설계입니다.

| 문서 | 원천 | 내용 |
|---|---|---|
| [1_DBMS_RAW_적재_설계.md](1_DBMS_RAW_적재_설계.md) | Db2, MS SQL, Oracle 같은 DB | 메타 테이블을 읽어 테이블마다 범용 Job을 돌리는 구조 |
| [2_Veeva_API_RAW_적재_설계.md](2_Veeva_API_RAW_적재_설계.md) | Veeva Vault REST API | 객체마다 VQL을 호출해 JSON을 받고 Presto SQL로 펼치는 구조 |

두 문서 모두 맨 위에 전체 구조 그림이 있고, 그 아래에 노드마다 하는 일을 적었습니다. 화면의 세부 속성값은 적지 않았습니다.

## 공통 규칙

- RAW 테이블 DDL은 미리 만들어 둡니다. 적재 Job이 테이블을 만들거나 컬럼을 바꾸지 않습니다.
- 모든 RAW 테이블 맨 앞에 관리 컬럼 4개를 둡니다: `btch_id`, `base_dt`, `ld_dtm`, `src_sys_cd`.
- `base_dt`로 파티션을 나누고, 다시 돌릴 때는 같은 `base_dt`를 지운 뒤 다시 넣습니다.
- 기준일자와 적재시각은 한국 시각으로 파이프라인에서 만들어 넘깁니다. DataStage 실행 환경 시계는 UTC입니다.
- 원천은 운영 DB/운영 Vault입니다. 읽기 전용 계정만 쓰고, 부하를 주는 정렬이나 전체 조회는 피합니다.
- 접속 주소, 계정, 비밀번호, 인증서 같은 실제 값은 이 저장소에 넣지 않습니다.
