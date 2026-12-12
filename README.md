# datastage_json

IBM DataStage(NextGen) 플로우와 오케스트레이션 파이프라인의 **JSON 정의**를 관리하는 저장소입니다.
화면에서 노드를 하나씩 놓지 않고, JSON 을 준비해 두었다가 import 하는 용도입니다.

> ⚠️ **public 저장소입니다.** 접속 정보(호스트, 계정, 비밀번호, API key), 고객사명, 실제 테이블 데이터는 올리지 마세요.
> export 할 때는 `--no-secrets` 를 쓰고, 커밋 전에 `python tools/check_json.py` 로 검사하세요.

## 폴더 구조

```
datastage_json/
├── datastage/                  # ETL 플로우 (DataStage flow JSON)
│   ├── raw/                    #   원천 → raw (원천 그대로 적재)
│   ├── bronze/                 #   raw → bronze
│   └── silver/                 #   bronze → silver (정제/통합)
├── orchestration/              # Orchestration Pipeline JSON (플로우 실행 순서/조건/스케줄)
├── parameter_sets/             # 공통 파라미터 셋 (환경별 값은 비밀값 없이)
├── templates/                  # 대량 생성용 템플릿 (화면에서 만든 대표 플로우를 export 한 것)
│   ├── datastage/
│   └── orchestration/
└── tools/                      # 생성기/검사 스크립트
    └── check_json.py           #   JSON 문법 + 비밀값 포함 여부 검사
```

레이어 폴더 안은 원천 시스템별로 한 단계 더 나눠도 됩니다. 예) `datastage/raw/oracle/`, `datastage/raw/veeva/`

## 이름 규칙 (제안)

| 대상 | 규칙 | 예 |
|---|---|---|
| ETL 플로우 | `DS_{레이어}_{원천}_{테이블}` | `DS_RAW_ORA_TB_ORDER`, `DS_SLV_CUSTOMER` |
| 오케스트레이션 | `PL_{주기}_{범위}` | `PL_DAILY_RAW_ORA`, `PL_DAILY_ALL` |
| 파라미터 셋 | `PS_{용도}` | `PS_ICEBERG_TARGET`, `PS_ORA_SOURCE` |
| 파일명 | 에셋 이름과 동일 + `.json` | `DS_RAW_ORA_TB_ORDER.json` |

- 레이어 약어: `RAW`, `BRZ`, `SLV`
- 원천 약어: `ORA`(Oracle), `MSS`(MS SQL), `DB2`, `VVA`(Veeva Vault) 등 팀에서 정해서 고정

## 작업 흐름

1. **템플릿 만들기**: 화면에서 대표 플로우를 하나 만든다 (예: Oracle 커넥터 → Transformer → Iceberg).
2. **export**: 비밀값 빼고 ZIP 으로 내보낸다.
   ```bash
   cpdctl dsjob export-zip --project <프로젝트> --name <플로우명> --file-name export.zip --no-secrets
   ```
   ZIP 을 풀어서 플로우 JSON 을 `templates/datastage/` 에 둔다.
3. **생성**: 테이블 목록(메타데이터)을 넣어 `tools/` 의 생성기로 플로우 JSON 을 레이어 폴더에 만든다.
4. **검사**: `python tools/check_json.py`
5. **import**: 화면의 ZIP import 또는 `cpdctl dsjob` 으로 프로젝트에 올린다.

오케스트레이션도 같은 방식입니다. 화면에서 대표 파이프라인을 만들어 export → `templates/orchestration/` → 생성/수정 → `orchestration/`.

## 커밋 전 체크리스트

- [ ] `python tools/check_json.py` 통과
- [ ] 접속 정보/비밀번호/API key 없음 (커넥션은 이름만 참조)
- [ ] 고객사명·실제 서버명 없음
- [ ] 파일명 = 에셋 이름
