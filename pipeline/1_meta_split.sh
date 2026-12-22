# [MetaTable] 메타 테이블을 한 번 읽어 시스템별 목록으로 나누기 (모든 Loop의 앞)
# 환경 변수: PRESTO_URL, PRESTO_USER, PRESTO_PASSWORD
#           SRC_SYS_CD (선택): 비우면 전체, 값이 있으면 그 시스템만 (쉼표로 여러 개: lims1,lims2)
#           BASE_DT    (선택): 비우면 오늘 한국 날짜, 재실행 때만 YYYY-MM-DD 로 지정
# 출력 변수: base_dt (String)
#           <시스템>_list (List) 를 시스템마다 하나씩. 예: lims1_list, lims2_list, eam_list
#           출력 변수 이름이 곧 시스템 이름이라, 시스템을 추가할 때는 출력 변수만 추가하면 됨

# 1) SSL 인증서: 연결 asset에 넣은 것과 같은 내용
cat > /tmp/wxd_ca.pem <<'PEM'
-----BEGIN CERTIFICATE-----
여기에 인증서 내용을 그대로 붙여 넣기
-----END CERTIFICATE-----
PEM

# 2) 여기부터는 고치지 않음
set -eu
: "${base_dt_PATH:?출력 변수 base_dt 를 추가하세요}"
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


# 출력 변수에서 시스템 목록 찾기 (<시스템>_list_PATH)
SYSTEMS=$(env | sed -n 's/^\([A-Za-z0-9_]*\)_list_PATH=.*/\1/p' | sort -u)
if [ -z "$SYSTEMS" ]; then echo "출력 변수 <시스템>_list (예: lims1_list) 를 하나 이상 추가하세요"; exit 1; fi
for s in $SYSTEMS; do
  case "$s" in *[!a-z0-9_]*) echo "출력 변수 ${s}_list: 시스템 이름은 소문자·숫자·밑줄만 (예: lims1_list)"; exit 1;; esac
done

# 실행 대상 시스템 (SRC_SYS_CD 가 비면 전체)
FILTER=$(printf '%s' "${SRC_SYS_CD:-}" | tr 'A-Z' 'a-z' | tr -d ' ')
if [ -n "$FILTER" ]; then
  case "$FILTER" in *[!a-z0-9_,]*) echo "SRC_SYS_CD 형식 오류: '$SRC_SYS_CD' (예: lims1 또는 lims1,lims2)"; exit 1;; esac
  IN=$(printf '%s' "$FILTER" | sed "s/[^,][^,]*/'&'/g")
  WHERE_SYS="AND lower(src_sys_cd) IN ($IN)"
else
  WHERE_SYS=""
fi

# 기준일 (BASE_DT 가 비면 오늘 한국 날짜)
BASE=${BASE_DT:-}
if [ -z "$BASE" ]; then BASE=$(TZ=KST-9 date '+%Y-%m-%d'); fi
case "$BASE" in [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]) ;; *) echo "BASE_DT 형식 오류: '$BASE' (예: 2026-12-22)"; exit 1;; esac

ROWS=$(query "SELECT lower(src_sys_cd), lower(src_tbl)
FROM raw_struct.temp.temp_tbl_meta
WHERE use_yn = 'Y' $WHERE_SYS
ORDER BY 1, 2")
TOTAL=$(printf '%s' "$ROWS" | jq 'length')
if [ "$TOTAL" -eq 0 ]; then echo "대상 테이블이 없습니다 (use_yn=Y, src_sys_cd=${FILTER:-전체})"; exit 1; fi

printf '%s' "$BASE" > "$base_dt_PATH"
echo "base_dt=$BASE, 대상 시스템=${FILTER:-전체}, 대상 테이블 ${TOTAL}개"

for s in $SYSTEMS; do
  LIST=$(printf '%s' "$ROWS" | jq -c --arg s "$s" '[.[] | select(.[0] == $s) | .[1]]')
  P="${s}_list_PATH"
  printf '%s' "$LIST" > "${!P}"
  N=$(printf '%s' "$LIST" | jq 'length'); B=$(printf '%s' "$LIST" | wc -c)
  echo "${s}_list: ${N}개 (${B} bytes) $LIST"
  if [ "$B" -gt 2000 ]; then echo "  경고: ${s}_list 가 2KB를 넘음. use_yn으로 나눠서 실행하세요"; fi
done

# 메타에는 있는데 출력 변수가 없는 시스템 (이번 실행에서 빠짐)
MISS=$(printf '%s' "$ROWS" | jq -r --arg sys " $(echo $SYSTEMS) " '[.[] | .[0] | . as $x | select(($sys | index(" " + $x + " ")) == null)] | unique | join(", ")')
if [ -n "$MISS" ]; then echo "경고: 출력 변수가 없어 이번 실행에서 빠진 시스템: $MISS (출력 변수 <시스템>_list 추가 필요)"; fi
