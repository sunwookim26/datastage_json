# 파이프라인: PL_DAILY_RAW_ORA_SALES  /  노드: INIT_LOAD_DT  (Run Bash script)
# 설명: 적재 기준일/실행 ID 결정 → 'LOAD_DT|RUN_ID' 출력
# 오류 처리: fail_on_error
# 노드의 환경 변수에 아래를 설정 (오른쪽은 파이프라인 식):
#   LOAD_DT_PARAM = params.LOAD_DT_PARAM
#   PIPELINE_CODE = 'RAW_ORA_SALES'

set -euo pipefail
# 적재 기준일: 파라미터가 비어 있으면 오늘(KST)
LOAD_DT="${LOAD_DT_PARAM:-}"
if [ -z "$LOAD_DT" ]; then LOAD_DT="$(TZ=Asia/Seoul date +%F)"; fi
if ! echo "$LOAD_DT" | grep -Eq '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'; then
  echo "LOAD_DT 형식 오류(YYYY-MM-DD): $LOAD_DT" >&2; exit 1
fi
RUN_ID="${PIPELINE_CODE}-$(TZ=Asia/Seoul date +%Y%m%dT%H%M%S)-${RANDOM}"
echo "LOAD_DT=$LOAD_DT RUN_ID=$RUN_ID" >&2
printf '%s|%s' "$LOAD_DT" "$RUN_ID"
