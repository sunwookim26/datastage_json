# 파이프라인: PL_DAILY_MASTER  /  노드: ENSURE_BRONZE_DDL  (Run Bash script)
# 설명: bronze 는 ORA_SALES 원천에만 의존 → VEEVA 실패와 무관하게 진행
# 오류 처리: fail_on_error
# 노드의 환경 변수에 아래를 설정 (오른쪽은 파이프라인 식):
#   PRESTO_URL = param_sets.PS_PRESTO.URL
#   PRESTO_USER = param_sets.PS_PRESTO.USER
#   PRESTO_PASSWORD = param_sets.PS_PRESTO.PASSWORD
#   CTL_CATALOG = param_sets.PS_ICEBERG.CATALOG
#   CTL_SCHEMA = param_sets.PS_ICEBERG.META_SCHEMA
#   TGT_CATALOG = param_sets.PS_ICEBERG.CATALOG

set -euo pipefail
run_sql() {
python3 - sql "$1" <<'DSOPS_PY'
#!/usr/bin/env python3
"""dsops: Orchestration Pipeline 의 'Run Bash script' 노드에서 쓰는 운영 스크립트 (표준 라이브러리만 사용).

Bash 노드에는 파일을 마운트할 수 없으므로, 이 파일 내용은 tools/build_samples.py 가
파이프라인 JSON 의 Bash 노드 스크립트 안에 heredoc 으로 통째로 넣는다.

    python3 - <subcommand> [options] <<'PY'
    ...(이 파일)...
    PY

하위 명령
  list-targets   제어 테이블에서 적재 대상 목록 → 루프용 텍스트 (항목 구분 ';', 필드 구분 '|')
  prepare        Iceberg 테이블 보장(CREATE IF NOT EXISTS) + 같은 적재일 파티션 삭제(재실행 대비)
                 + 증분 기준값 계산 → stdout 으로 WHERE 조건(DBMS) 또는 기준 시각(API)
  veeva-extract  Vault 인증 → VQL 페이지 반복 호출 → CSV → Object Storage 업로드 → stdout 으로 객체 키
  log            적재 결과를 로그 테이블에 기록
  check-run      이번 실행에 실패 건이 있으면 exit 1 (파이프라인 최종 실패 처리용)
  sql            임의 SQL 실행 (운영 점검용)

stdout 에는 다음 노드가 쓸 값만 출력하고, 진행 로그는 모두 stderr 로 보낸다.

환경 변수 (파이프라인에서 파라미터 셋 값을 넘겨준다)
  PRESTO_URL, PRESTO_USER, PRESTO_PASSWORD     watsonx.data Presto (예: https://host:8443)
  CTL_CATALOG(기본 iceberg_data), CTL_SCHEMA(기본 meta)
  VAULT_DNS, VAULT_API_VERSION(기본 v25.3), VAULT_USER, VAULT_PASSWORD, VAULT_CLIENT_ID
  COS_ENDPOINT, COS_REGION, COS_BUCKET, COS_ACCESS_KEY, COS_SECRET_KEY, COS_PREFIX(기본 landing)
"""
import argparse
import base64
import csv
import datetime as dt
import hashlib
import hmac
import io
import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ITEM_SEP = ";"      # 루프 항목 구분자
FIELD_SEP = "|"     # 항목 안 필드 구분자
ITEM_FIELDS = ["ctl_id", "src_kind", "src_dbms", "src_schema", "src_object",
               "tgt_schema", "tgt_table", "load_type", "incr_column"]
LOAD_DT_COL = "_load_dt"


def log(msg):
    print(f"[dsops {dt.datetime.now():%H:%M:%S}] {msg}", file=sys.stderr, flush=True)


def env(name, default=None, required=True):
    v = os.environ.get(name, default)
    if required and (v is None or v == ""):
        raise SystemExit(f"환경 변수 {name} 가 필요합니다")
    return v


def ssl_context():
    if os.environ.get("DSOPS_INSECURE_SSL") == "1":     # 사설 인증서 테스트용. 운영에서는 CA 를 등록할 것
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    return None


def http(method, url, data=None, headers=None, timeout=120, retries=4):
    """재시도(429/5xx/네트워크 오류, 지수 백오프) 포함 HTTP 호출. (status, headers, body bytes) 반환."""
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=ssl_context()) as r:
                return r.status, dict(r.headers), r.read()
        except urllib.error.HTTPError as e:
            body = e.read()
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                wait = int(e.headers.get("Retry-After", 0) or 0) or 2 ** (attempt + 1)
                log(f"HTTP {e.code} {url} → {wait}s 후 재시도")
                time.sleep(wait)
                continue
            raise RuntimeError(f"HTTP {e.code} {method} {url}: {body[:500]!r}")
        except urllib.error.URLError as e:
            if attempt < retries:
                log(f"연결 오류 {e.reason} → 재시도")
                time.sleep(2 ** (attempt + 1))
                continue
            raise


# ---------------------------------------------------------------------------------
# Presto (REST: POST /v1/statement → nextUri 반복)
# ---------------------------------------------------------------------------------
def sql_lit(v):
    return "NULL" if v is None else "'" + str(v).replace("'", "''") + "'"


def presto(sql, catalog=None, schema=None):
    url = env("PRESTO_URL").rstrip("/") + "/v1/statement"
    user = env("PRESTO_USER")
    headers = {"X-Presto-User": user, "Content-Type": "text/plain"}
    pw = os.environ.get("PRESTO_PASSWORD")
    if pw:
        headers["Authorization"] = "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()
    if catalog:
        headers["X-Presto-Catalog"] = catalog
    if schema:
        headers["X-Presto-Schema"] = schema
    log("SQL: " + " ".join(sql.split())[:300])
    _, _, body = http("POST", url, data=sql.encode(), headers=headers)
    res = json.loads(body)
    rows, columns = [], None
    while True:
        if res.get("error"):
            err = res["error"]
            raise RuntimeError(f"Presto 오류 {err.get('errorName')}: {err.get('message')}")
        columns = columns or [c["name"] for c in res.get("columns") or []] or None
        rows.extend(res.get("data") or [])
        nxt = res.get("nextUri")
        if not nxt:
            break
        _, _, body = http("GET", nxt, headers=headers)
        res = json.loads(body)
    return columns or [], rows


def ctl_table(name):
    return f"{env('CTL_CATALOG', 'iceberg_data')}.{env('CTL_SCHEMA', 'meta')}.{name}"


# ---------------------------------------------------------------------------------
# 항목(루프 1건) 직렬화
# ---------------------------------------------------------------------------------
def encode_item(row):
    vals = ["" if row.get(f) is None else str(row[f]) for f in ITEM_FIELDS]
    for v in vals:
        if ITEM_SEP in v or FIELD_SEP in v:
            raise ValueError(f"제어 테이블 값에 구분자({ITEM_SEP} {FIELD_SEP})가 들어 있음: {v}")
    return FIELD_SEP.join(vals)


def decode_item(text):
    parts = text.strip().split(FIELD_SEP)
    if len(parts) != len(ITEM_FIELDS):
        raise ValueError(f"항목 형식 오류(필드 {len(ITEM_FIELDS)}개 필요): {text}")
    return dict(zip(ITEM_FIELDS, parts))


def ctl_row(ctl_id):
    cols, rows = presto(f"SELECT * FROM {ctl_table('ctl_ingest_target')} WHERE ctl_id = {sql_lit(ctl_id)}")
    if not rows:
        raise SystemExit(f"제어 테이블에 {ctl_id} 없음")
    return dict(zip(cols, rows[0]))


# ---------------------------------------------------------------------------------
# list-targets
# ---------------------------------------------------------------------------------
def cmd_list_targets(a):
    where = ["use_yn = 'Y'", f"src_system = {sql_lit(a.src_system)}"]
    if a.kind:
        where.append(f"src_kind = {sql_lit(a.kind)}")
    cols, rows = presto(f"SELECT {', '.join(ITEM_FIELDS)} FROM {ctl_table('ctl_ingest_target')} "
                        f"WHERE {' AND '.join(where)} ORDER BY load_order, ctl_id")
    items = [encode_item(dict(zip(cols, r))) for r in rows]
    log(f"대상 {len(items)}건")
    if not items and a.fail_if_empty:
        raise SystemExit("적재 대상이 없습니다")
    sys.stdout.write(ITEM_SEP.join(items))


# ---------------------------------------------------------------------------------
# prepare: DDL 보장 → 파티션 삭제 → 증분 기준값
# ---------------------------------------------------------------------------------
def watermark_literal(dbms, value):
    """증분 기준값을 원천 DBMS 의 리터럴로 (Presto 에서 읽은 값은 'YYYY-MM-DD HH:MM:SS.ffffff' 문자열)."""
    s = str(value)
    if re.fullmatch(r"-?\d+(\.\d+)?", s):            # 숫자형 증분 키 (시퀀스 등)
        return s
    ts = s.replace("T", " ")[:26]
    if dbms == "oracle":
        return f"TO_TIMESTAMP('{ts}', 'YYYY-MM-DD HH24:MI:SS.FF6')"
    if dbms == "db2":
        return f"TIMESTAMP('{ts}')"
    if dbms == "mssql":
        return f"CONVERT(DATETIME2, '{ts}', 121)"
    return sql_lit(ts)                               # mysql 등


def cmd_prepare(a):
    item = decode_item(a.item)
    row = ctl_row(item["ctl_id"])
    tgt = f"{env('TGT_CATALOG', 'iceberg_data')}.{item['tgt_schema']}.{item['tgt_table']}"

    ddl = (row.get("iceberg_ddl") or "").strip().rstrip(";")
    if not ddl:
        raise SystemExit(f"{item['ctl_id']}: 제어 테이블에 iceberg_ddl 이 없습니다 (type_converting 결과를 등록하세요)")
    if not re.match(r"(?is)^\s*(--[^\n]*\n\s*)*CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\b", ddl):
        raise SystemExit(f"{item['ctl_id']}: iceberg_ddl 은 'CREATE TABLE IF NOT EXISTS' 여야 합니다 (기존 테이블 보호)")
    presto(ddl)

    # 같은 적재일 재실행 대비: 해당 파티션 삭제 (파티션 컬럼 조건이라 메타데이터 삭제로 처리됨)
    presto(f"DELETE FROM {tgt} WHERE {LOAD_DT_COL} = DATE {sql_lit(a.load_dt)}")

    if item["load_type"].upper() != "INCR" or not item["incr_column"]:
        out = "1=1" if item["src_kind"] == "DBMS" else ""
    else:
        _, rows = presto(f"SELECT CAST(max({item['incr_column']}) AS varchar) FROM {tgt}")
        mx = rows[0][0] if rows and rows[0] else None
        if mx is None:
            log("대상 테이블이 비어 있음 → 전체 적재")
            out = "1=1" if item["src_kind"] == "DBMS" else ""
        elif item["src_kind"] == "DBMS":
            out = f"{item['incr_column']} > {watermark_literal(item['src_dbms'], mx)}"
        else:
            out = str(mx)
    extra = (row.get("extract_where") or "").strip()
    if extra and item["src_kind"] == "DBMS":
        out = f"({out}) AND ({extra})"
    log(f"기준: {out or '(전체)'}")
    sys.stdout.write(out)


# ---------------------------------------------------------------------------------
# Object Storage (S3 호환, SigV4 PUT) - IBM COS HMAC 키 사용
# ---------------------------------------------------------------------------------
def _sign(key, msg):
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def sigv4_headers(method, url, region, access_key, secret_key, payload_hash, headers=None, now=None, service="s3"):
    """AWS SigV4 Authorization 헤더 계산. headers 에 서명할 추가 헤더를 넣는다."""
    now = now or dt.datetime.utcnow()
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date = now.strftime("%Y%m%d")
    u = urllib.parse.urlsplit(url)
    hdrs = {k.lower(): str(v).strip() for k, v in (headers or {}).items()}
    hdrs.update({"host": u.netloc, "x-amz-date": amz_date, "x-amz-content-sha256": payload_hash})
    signed = ";".join(sorted(hdrs))
    canonical_headers = "".join(f"{k}:{hdrs[k]}\n" for k in sorted(hdrs))
    path = urllib.parse.quote(u.path or "/", safe="/~")
    query = "&".join(sorted(u.query.split("&"))) if u.query else ""
    canonical = "\n".join([method, path, query, canonical_headers, signed, payload_hash])
    scope = f"{date}/{region}/{service}/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    k = _sign(("AWS4" + secret_key).encode(), date)
    k = _sign(_sign(_sign(k, region), service), "aws4_request")
    signature = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    hdrs["authorization"] = (f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
                             f"SignedHeaders={signed}, Signature={signature}")
    return hdrs


def cos_put(key, data, content_type="text/csv"):
    url = f"{env('COS_ENDPOINT').rstrip('/')}/{env('COS_BUCKET')}/{urllib.parse.quote(key, safe='/=._-')}"
    payload_hash = hashlib.sha256(data).hexdigest()
    hdrs = sigv4_headers("PUT", url, env("COS_REGION", "us-south"), env("COS_ACCESS_KEY"), env("COS_SECRET_KEY"),
                         payload_hash, {"content-type": content_type})
    hdrs.pop("host", None)
    http("PUT", url, data=data, headers=hdrs)
    log(f"업로드 완료: s3://{env('COS_BUCKET')}/{key} ({len(data):,} bytes)")


# ---------------------------------------------------------------------------------
# Veeva Vault: 인증 → VQL → next_page 반복
# ---------------------------------------------------------------------------------
class Vault:
    def __init__(self):
        self.base = f"https://{env('VAULT_DNS')}" if "://" not in env("VAULT_DNS") else env("VAULT_DNS")
        self.ver = env("VAULT_API_VERSION", "v25.3")
        self.client_id = os.environ.get("VAULT_CLIENT_ID", "datastage-raw-ingest")
        self.session = None
        self.calls = 0

    def _headers(self):
        h = {"Accept": "application/json", "X-VaultAPI-ClientID": self.client_id}
        if self.session:
            h["Authorization"] = self.session
        return h

    def _check(self, body):
        res = json.loads(body)
        if res.get("responseStatus") not in ("SUCCESS", "WARNING"):
            raise RuntimeError(f"Vault 오류: {json.dumps(res.get('errors') or res)[:500]}")
        return res

    def _throttle(self, headers):
        # 버스트 한도가 거의 소진되면 잠시 대기 (Vault 는 남은 호출 수를 응답 헤더로 알려준다)
        remain = headers.get("X-VaultAPI-BurstLimitRemaining")
        if remain is not None and remain.isdigit() and int(remain) < 20:
            log(f"버스트 한도 잔여 {remain} → 30초 대기")
            time.sleep(30)

    def auth(self):
        data = urllib.parse.urlencode({"username": env("VAULT_USER"), "password": env("VAULT_PASSWORD")}).encode()
        h = self._headers()
        h["Content-Type"] = "application/x-www-form-urlencoded"
        _, _, body = http("POST", f"{self.base}/api/{self.ver}/auth", data=data, headers=h)
        self.session = self._check(body)["sessionId"]
        log("Vault 인증 완료")

    def query(self, vql):
        """VQL 실행 후 next_page 를 따라가며 모든 페이지를 순서대로 yield."""
        if not self.session:
            self.auth()
        h = self._headers()
        h["Content-Type"] = "application/x-www-form-urlencoded"
        url, data = f"{self.base}/api/{self.ver}/query", urllib.parse.urlencode({"q": vql}).encode()
        page = 0
        while url:
            st, hd, body = http("POST", url, data=data, headers=h)
            self.calls += 1
            res = self._check(body)
            page += 1
            details = res.get("responseDetails", {})
            log(f"page {page}: {details.get('size')}건 (전체 {details.get('total')})")
            yield res.get("data") or []
            self._throttle(hd)
            nxt = details.get("next_page")
            url = (self.base + nxt if nxt and nxt.startswith("/") else nxt) or None
            data = b""                               # next_page 는 원래 쿼리 정보를 담고 있어 본문 없이 POST


def vql_for(row, watermark):
    cols = [c.strip() for c in (row.get("src_columns") or "").split(",") if c.strip()]
    if not cols:
        raise SystemExit(f"{row['ctl_id']}: src_columns(VQL 필드 목록)이 비어 있습니다")
    vql = f"SELECT {', '.join(cols)} FROM {row['src_object']}"
    conds = []
    if watermark and row.get("incr_column"):
        ts = str(watermark).replace(" ", "T")[:19] + ".000Z"
        conds.append(f"{row['incr_column']} > '{ts}'")
    if (row.get("extract_where") or "").strip():
        conds.append(f"({row['extract_where'].strip()})")
    if conds:
        vql += " WHERE " + " AND ".join(conds)
    if row.get("incr_column"):
        vql += f" ORDER BY {row['incr_column']} ASC"
    return vql, cols


def cmd_veeva_extract(a):
    item = decode_item(a.item)
    row = ctl_row(item["ctl_id"])
    vql, cols = vql_for(row, a.watermark)
    log(f"VQL: {vql}")
    vault = Vault()
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(cols)
    n = 0
    for page in vault.query(vql):
        for rec in page:
            w.writerow(["" if rec.get(c) is None else
                        (json.dumps(rec[c], ensure_ascii=False) if isinstance(rec[c], (list, dict)) else rec[c])
                        for c in cols])
            n += 1
    key = f"{env('COS_PREFIX', 'landing')}/veeva/{item['src_object']}/{LOAD_DT_COL}={a.load_dt}/{item['src_object']}.csv"
    cos_put(key, buf.getvalue().encode("utf-8"))
    log(f"{item['src_object']}: {n:,}건, API 호출 {vault.calls}회")
    sys.stdout.write(key)


# ---------------------------------------------------------------------------------
# log / check-run / sql
# ---------------------------------------------------------------------------------
def cmd_log(a):
    item = decode_item(a.item)
    msg = (a.message or "")[:1000]
    presto(f"INSERT INTO {ctl_table('ctl_ingest_log')} "
           f"(run_id, ctl_id, {LOAD_DT_COL}, status, message, logged_at) VALUES "
           f"({sql_lit(a.run_id)}, {sql_lit(item['ctl_id'])}, DATE {sql_lit(a.load_dt)}, "
           f"{sql_lit(a.status.upper())}, {sql_lit(msg)}, current_timestamp)")


def cmd_check_run(a):
    _, rows = presto(f"SELECT ctl_id, message FROM {ctl_table('ctl_ingest_log')} "
                     f"WHERE run_id = {sql_lit(a.run_id)} AND status = 'FAIL'")
    if rows:
        for r in rows:
            log(f"실패: {r[0]} {r[1] or ''}")
        sys.stdout.write(f"FAIL {len(rows)}")
        raise SystemExit(1)
    sys.stdout.write("OK")


def cmd_sql(a):
    cols, rows = presto(a.statement)
    if cols:
        print("\t".join(cols))
    for r in rows:
        print("\t".join("" if v is None else str(v) for v in r))


def main(argv=None):
    p = argparse.ArgumentParser(prog="dsops")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("list-targets")
    s.add_argument("--src-system", required=True)
    s.add_argument("--kind", choices=["DBMS", "API"])
    s.add_argument("--fail-if-empty", action="store_true")
    s = sub.add_parser("prepare")
    s.add_argument("--item", required=True)
    s.add_argument("--load-dt", required=True)
    s = sub.add_parser("veeva-extract")
    s.add_argument("--item", required=True)
    s.add_argument("--load-dt", required=True)
    s.add_argument("--watermark", default="")
    s = sub.add_parser("log")
    s.add_argument("--item", required=True)
    s.add_argument("--run-id", required=True)
    s.add_argument("--load-dt", required=True)
    s.add_argument("--status", required=True, choices=["SUCCESS", "FAIL", "success", "fail"])
    s.add_argument("--message", default="")
    s = sub.add_parser("check-run")
    s.add_argument("--run-id", required=True)
    s = sub.add_parser("sql")
    s.add_argument("statement")
    a = p.parse_args(argv)
    if getattr(a, "load_dt", None) and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", a.load_dt):
        raise SystemExit(f"--load-dt 형식은 YYYY-MM-DD: {a.load_dt}")
    {"list-targets": cmd_list_targets, "prepare": cmd_prepare, "veeva-extract": cmd_veeva_extract,
     "log": cmd_log, "check-run": cmd_check_run, "sql": cmd_sql}[a.cmd](a)


if __name__ == "__main__":
    main()
DSOPS_PY
}
run_sql "$(cat <<'SQL'
CREATE SCHEMA IF NOT EXISTS iceberg_data.bronze
SQL
)"
run_sql "$(cat <<'SQL'
CREATE TABLE IF NOT EXISTS iceberg_data.bronze.sales_order (
    order_id        decimal(12,0),     -- PK
    order_no        varchar,
    order_dtm       timestamp,
    order_ym        varchar,           -- 파생: yyyyMM
    order_amt       decimal(18,2),     -- NULL → 0
    order_stat      varchar,
    cust_id         decimal(10,0),
    cust_nm         varchar,           -- 고객 미존재 시 NULL
    cust_grade      varchar,           -- 고객 미존재/NULL → 'UNKNOWN'
    region_cd       varchar,
    cust_match_yn   varchar,           -- 고객 조인 성공 여부 Y/N
    _src_load_dt    date,              -- 원천 raw 적재일
    _brz_load_ts    timestamp          -- bronze 적재 시각
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['order_ym']
)
SQL
)"
