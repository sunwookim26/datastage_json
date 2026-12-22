# [파이프라인 노드 1] 메타 테이블에서 대상 테이블 목록 읽기 (Loop 밖)
# 환경 변수: PRESTO_URL, PRESTO_USER, PRESTO_PASSWORD, SRC_SYS_CD / 출력 변수: target_list, base_dt

# 1) SSL 인증서: 연결 asset에 넣은 것과 같은 내용
cat > /tmp/wxd_ca.pem <<'PEM'
-----BEGIN CERTIFICATE-----
여기에 인증서 내용을 그대로 붙여 넣기
-----END CERTIFICATE-----
PEM

# 2) 여기부터는 고치지 않음
set -eu
: "${target_list_PATH:?출력 변수 target_list 를 추가하세요}" "${base_dt_PATH:?출력 변수 base_dt 를 추가하세요}"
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

ROWS=$(query "SELECT lower(src_tbl)
FROM raw_struct.temp.temp_tbl_meta
WHERE lower(src_sys_cd) = lower('$SRC_SYS_CD') AND use_yn = 'Y'
ORDER BY 1")
LIST=$(printf '%s' "$ROWS" | jq -c 'map(.[0])')
N=$(printf '%s' "$LIST" | jq 'length')
if [ "$N" -eq 0 ]; then echo "대상 테이블이 없습니다 (src_sys_cd=$SRC_SYS_CD, use_yn=Y)"; exit 1; fi
BYTES=$(printf '%s' "$LIST" | wc -c)
echo "대상 테이블 ${N}개, 목록 크기 ${BYTES} bytes"
if [ "$BYTES" -gt 2000 ]; then echo "경고: 목록이 2KB를 넘음. use_yn으로 나눠서 실행하세요"; fi
printf '%s' "$LIST" > "$target_list_PATH"
BASE_DT=$(TZ=KST-9 date '+%Y-%m-%d')          # 배치 기준일 (한국 날짜, 서버 시간대와 무관)
printf '%s' "$BASE_DT" > "$base_dt_PATH"
echo "base_dt=$BASE_DT"
echo "$LIST"
