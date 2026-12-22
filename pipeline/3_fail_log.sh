# [파이프라인 실패 처리 노드] fail_log 에 한 행 기록 (Loop 안, 실패한 노드 다음)
# 환경 변수: PRESTO_URL, PRESTO_USER, PRESTO_PASSWORD, SRC_SYS_CD,
#           TBL(= Loop의 item), BASE_DT(= 1번 노드의 base_dt), FAIL_STEP(table_info 또는 job),
#           ERR_MSG(선택), JOB_RUN_ID(선택) / 출력 변수: 없음

# 1) SSL 인증서: 연결 asset에 넣은 것과 같은 내용
cat > /tmp/wxd_ca.pem <<'PEM'
-----BEGIN CERTIFICATE-----
여기에 인증서 내용을 그대로 붙여 넣기
-----END CERTIFICATE-----
PEM

# 2) 여기부터는 고치지 않음
set -eu
PW="$PRESTO_PASSWORD"
if [ -f "$PW" ]; then PW=$(cat "$PW"); fi
ESC=$(printf '%s' "$PRESTO_USER:$PW" | sed 's/[\\"]/\\&/g')
call() {
  printf 'user = "%s"\n' "$ESC" | curl -sS -f --max-time 60 \
    --cacert /tmp/wxd_ca.pem -K - -H "X-Presto-User: $PRESTO_USER" "$@"
}
query() {   # $1 = SQL, 결과 행을 JSON 배열로 출력
  local res next err rows='[]'
  res=$(call -X POST --data-binary "$1" "${PRESTO_URL%/}/v1/statement") || { echo "Presto 호출 실패" >&2; return 1; }
  while true; do
    if ! printf '%s' "$res" | jq -e 'type == "object"' >/dev/null 2>&1; then
      echo "Presto 응답이 JSON이 아님 (PRESTO_URL이 Presto 엔진 주소인지 확인): $(printf '%s' "$res" | head -c 200 | tr '\n' ' ')" >&2
      return 1
    fi
    err=$(printf '%s' "$res" | jq -r '.error.message // empty')
    if [ -n "$err" ]; then echo "Presto 오류: $err" >&2; return 1; fi
    rows=$(printf '%s' "$res" | jq -c --argjson r "$rows" '$r + (.data // [])')
    next=$(printf '%s' "$res" | jq -r '.nextUri // empty')
    if [ -z "$next" ]; then break; fi
    res=$(call "$next") || { echo "Presto 호출 실패" >&2; return 1; }
  done
  printf '%s' "$rows"
}
case "$SRC_SYS_CD" in *[!A-Za-z0-9_]*|"") echo "SRC_SYS_CD 형식 오류: '$SRC_SYS_CD'"; exit 1;; esac

TBL=$(printf '%s' "${TBL:-}" | jq -r '(fromjson? // .) | if type == "array" then .[0] else . end' 2>/dev/null || printf '%s' "${TBL:-}")
sq() { printf '%s' "$1" | head -c 1000 | tr '\r\n' '  ' | sed "s/'/''/g"; }   # SQL 문자열용 (작은따옴표 이스케이프)
case "${BASE_DT:-}" in [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]) BD="DATE '$BASE_DT'";; *) BD="NULL";; esac
NOW=$(TZ=KST-9 date '+%Y-%m-%d %H:%M:%S')
SQL="INSERT INTO raw_struct.temp.fail_log
VALUES ($BD, '$(sq "$SRC_SYS_CD")', '$(sq "${TBL:-}")', '$(sq "${FAIL_STEP:-}")',
        '$(sq "${ERR_MSG:-}")', '$(sq "${JOB_RUN_ID:-}")', TIMESTAMP '$NOW')"
query "$SQL" > /dev/null
echo "fail_log 기록: tbl=${TBL:-} step=${FAIL_STEP:-} base_dt=${BASE_DT:-}"
