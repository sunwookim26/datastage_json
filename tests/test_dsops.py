"""scripts/dsops.py 테스트 — 가짜 Presto / Veeva Vault / Object Storage 서버로 실제 HTTP 호출을 검증.

python -m unittest discover -s tests -v
"""
import importlib.util
import json
import os
import subprocess
import sys
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DSOPS = os.path.join(ROOT, "scripts", "dsops.py")

spec = importlib.util.spec_from_file_location("dsops", DSOPS)
dsops = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dsops)

CTL_COLS = ["ctl_id", "src_system", "src_kind", "src_dbms", "src_schema", "src_object", "src_columns",
            "tgt_schema", "tgt_table", "load_type", "incr_column", "extract_where", "iceberg_ddl",
            "load_order", "use_yn"]
CTL_ROWS = [
    ["ORA_SALES.SALES.TB_ORDER", "ORA_SALES", "DBMS", "oracle", "SALES", "TB_ORDER", None, "raw",
     "ora_sales__tb_order", "INCR", "UPD_DTM", "ORDER_STAT <> 'X'",
     "CREATE TABLE IF NOT EXISTS iceberg_data.raw.ora_sales__tb_order (order_id decimal(12,0))", 1, "Y"],
    ["VEEVA.product__v", "VEEVA", "API", "veeva", "", "product__v", "id, name__v, modified_date__v", "raw",
     "veeva__product__v", "INCR", "modified_date__v", None,
     "CREATE TABLE IF NOT EXISTS iceberg_data.raw.veeva__product__v (id varchar)", 1, "Y"],
]


class State:
    sql = []
    max_value = "2026-12-10 23:59:59.123456"
    vault_calls = []
    query_failures = 1          # 첫 query 호출은 429 로 실패시켜 재시도 확인
    puts = {}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _json(self, obj, status=200, headers=None):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    # --- Presto ---
    def presto_result(self, sql):
        s = " ".join(sql.split())
        if "FROM iceberg_data.meta.ctl_ingest_target" in s and s.startswith("SELECT *"):
            ctl_id = s.split("ctl_id = '")[1].split("'")[0]
            return CTL_COLS, [r for r in CTL_ROWS if r[0] == ctl_id]
        if "FROM iceberg_data.meta.ctl_ingest_target" in s:
            cols = dsops.ITEM_FIELDS
            idx = [CTL_COLS.index(c) for c in cols]
            kind = "DBMS" if "'DBMS'" in s else "API"
            return cols, [[r[i] for i in idx] for r in CTL_ROWS if r[2] == kind]
        if s.startswith("SELECT CAST(max("):
            return ["_col0"], [[State.max_value]]
        if "status = 'FAIL'" in s:
            return ["ctl_id", "message"], [["X", "boom"]] if "run-fail" in s else []
        return [], []

    def do_POST(self):
        body = self._body()
        u = urllib.parse.urlsplit(self.path)
        if u.path == "/v1/statement":
            sql = body.decode()
            State.sql.append(sql)
            assert self.headers["Authorization"].startswith("Basic ")
            cols, rows = self.presto_result(sql)
            # 첫 응답은 데이터 없이 nextUri 만 → 클라이언트가 따라가야 함
            State.pending = (cols, rows)
            return self._json({"id": "q1", "nextUri": f"http://{self.headers['Host']}/v1/statement/q1/1",
                               "stats": {"state": "QUEUED"}})
        if u.path == "/api/v25.3/auth":
            form = urllib.parse.parse_qs(body.decode())
            assert form["username"] == ["user@vault"]
            return self._json({"responseStatus": "SUCCESS", "sessionId": "SESSION123"})
        if u.path.startswith("/api/v25.3/query"):
            assert self.headers["Authorization"] == "SESSION123"
            State.vault_calls.append((self.path, body.decode()))
            if State.query_failures > 0:
                State.query_failures -= 1
                return self._json({"responseStatus": "FAILURE"}, status=429, headers={"Retry-After": "1"})
            if u.path == "/api/v25.3/query":
                return self._json({"responseStatus": "SUCCESS",
                                   "responseDetails": {"size": 2, "total": 3,
                                                       "next_page": "/api/v25.3/query/abc?pagesize=2&pageoffset=2"},
                                   "data": [{"id": "1", "name__v": "A, \"quoted\"", "modified_date__v": "t1"},
                                            {"id": "2", "name__v": None, "modified_date__v": "t2"}]},
                                  headers={"X-VaultAPI-BurstLimitRemaining": "1999"})
            return self._json({"responseStatus": "SUCCESS", "responseDetails": {"size": 1, "total": 3},
                               "data": [{"id": "3", "name__v": "C", "modified_date__v": "t3"}]})
        self._json({"error": "not found"}, status=404)

    def do_GET(self):
        if self.path.startswith("/v1/statement/q1/1"):
            cols, rows = State.pending
            return self._json({"id": "q1", "columns": [{"name": c} for c in cols], "data": rows,
                               "stats": {"state": "FINISHED"}})
        self._json({}, status=404)

    def do_PUT(self):
        assert self.headers["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=AK/")
        State.puts[self.path] = self._body()
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()


class DsopsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{cls.server.server_address[1]}"
        cls.env = dict(os.environ, PRESTO_URL=base, PRESTO_USER="ibmlhapikey", PRESTO_PASSWORD="pw",
                       VAULT_DNS=base, VAULT_USER="user@vault", VAULT_PASSWORD="pw",
                       COS_ENDPOINT=base, COS_BUCKET="bkt", COS_ACCESS_KEY="AK", COS_SECRET_KEY="SK")

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def run_dsops(self, *args, expect=0):
        # 파이프라인 Bash 노드와 같은 방식: python3 - <args> < dsops.py
        with open(DSOPS, "rb") as f:
            p = subprocess.run([sys.executable, "-", *args], stdin=f, capture_output=True, env=self.env)
        self.assertEqual(p.returncode, expect, p.stderr.decode())
        return p.stdout.decode()

    def test_sigv4_aws_test_vector(self):
        # AWS 문서의 공개 예제(PUT Object, 'Welcome to Amazon S3.')와 서명이 정확히 같아야 함
        import datetime as dt
        import hashlib
        key, secret, now = "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", dt.datetime(2013, 5, 24)
        h = dsops.sigv4_headers(
            "PUT", "https://examplebucket.s3.amazonaws.com/test$file.text", "us-east-1", key, secret,
            hashlib.sha256(b"Welcome to Amazon S3.").hexdigest(),
            {"date": "Fri, 24 May 2013 00:00:00 GMT", "x-amz-storage-class": "REDUCED_REDUNDANCY"}, now=now)
        self.assertTrue(h["authorization"].endswith(
            "Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"), h["authorization"])
        # GET Object 예제 (Range 헤더)
        h = dsops.sigv4_headers("GET", "https://examplebucket.s3.amazonaws.com/test.txt", "us-east-1", key, secret,
                                hashlib.sha256(b"").hexdigest(), {"range": "bytes=0-9"}, now=now)
        self.assertTrue(h["authorization"].endswith(
            "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"), h["authorization"])

    def test_list_targets(self):
        out = self.run_dsops("list-targets", "--src-system", "ORA_SALES", "--kind", "DBMS")
        self.assertEqual(out, "ORA_SALES.SALES.TB_ORDER|DBMS|oracle|SALES|TB_ORDER|raw|ora_sales__tb_order|INCR|UPD_DTM")
        item = dsops.decode_item(out.split(";")[0])
        self.assertEqual(item["tgt_table"], "ora_sales__tb_order")

    def test_prepare_dbms_incremental(self):
        State.sql.clear()
        item = "ORA_SALES.SALES.TB_ORDER|DBMS|oracle|SALES|TB_ORDER|raw|ora_sales__tb_order|INCR|UPD_DTM"
        out = self.run_dsops("prepare", "--item", item, "--load-dt", "2026-12-11")
        self.assertEqual(out, "(UPD_DTM > TO_TIMESTAMP('2026-12-10 23:59:59.123456', 'YYYY-MM-DD HH24:MI:SS.FF6'))"
                              " AND (ORDER_STAT <> 'X')")
        joined = "\n".join(State.sql)
        self.assertIn("CREATE TABLE IF NOT EXISTS iceberg_data.raw.ora_sales__tb_order", joined)
        self.assertIn("DELETE FROM iceberg_data.raw.ora_sales__tb_order WHERE _load_dt = DATE '2026-12-11'", joined)
        # DDL → 파티션 삭제 → 기준값 순서여야 재실행이 안전함
        order = [next(i for i, s in enumerate(State.sql) if k in s) for k in ("CREATE TABLE", "DELETE FROM", "max(")]
        self.assertEqual(order, sorted(order))

    def test_prepare_empty_target_full(self):
        State.max_value = None
        try:
            item = "ORA_SALES.SALES.TB_ORDER|DBMS|oracle|SALES|TB_ORDER|raw|ora_sales__tb_order|INCR|UPD_DTM"
            out = self.run_dsops("prepare", "--item", item, "--load-dt", "2026-12-11")
            self.assertEqual(out, "(1=1) AND (ORDER_STAT <> 'X')")
        finally:
            State.max_value = "2026-12-10 23:59:59.123456"

    def test_veeva_extract_paginates_and_uploads(self):
        State.vault_calls.clear()
        State.query_failures = 1
        item = "VEEVA.product__v|API|veeva||product__v|raw|veeva__product__v|INCR|modified_date__v"
        out = self.run_dsops("veeva-extract", "--item", item, "--load-dt", "2026-12-11",
                             "--watermark", "2026-12-10 23:59:59.123")
        self.assertEqual(out, "landing/veeva/product__v/_load_dt=2026-12-11/product__v.csv")
        # 429 재시도 1회 + 1페이지 + next_page 1회
        self.assertEqual(len(State.vault_calls), 3)
        q = urllib.parse.parse_qs(State.vault_calls[1][1])["q"][0]
        self.assertEqual(q, "SELECT id, name__v, modified_date__v FROM product__v "
                            "WHERE modified_date__v > '2026-12-10T23:59:59.000Z' ORDER BY modified_date__v ASC")
        self.assertTrue(State.vault_calls[2][0].startswith("/api/v25.3/query/abc?pagesize=2&pageoffset=2"))
        csv_text = State.puts["/bkt/landing/veeva/product__v/_load_dt=2026-12-11/product__v.csv"].decode()
        self.assertEqual(csv_text.splitlines(), ["id,name__v,modified_date__v", '1,"A, ""quoted""",t1', "2,,t2", "3,C,t3"])

    def test_log_and_check_run(self):
        State.sql.clear()
        item = "ORA_SALES.SALES.TB_ORDER|DBMS|oracle|SALES|TB_ORDER|raw|ora_sales__tb_order|INCR|UPD_DTM"
        self.run_dsops("log", "--item", item, "--run-id", "r1", "--load-dt", "2026-12-11",
                       "--status", "FAIL", "--message", "it's broken")
        self.assertIn("'it''s broken'", State.sql[-1])
        self.assertEqual(self.run_dsops("check-run", "--run-id", "run-ok"), "OK")
        self.assertEqual(self.run_dsops("check-run", "--run-id", "run-fail", expect=1), "FAIL 1")

    # --- 파이프라인 JSON 에 들어간 Bash 스크립트를 그대로 실행 -------------------------------
    def pipeline_script(self, rel, label):
        with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
            d = json.load(f)
        for p in d["pipelines"]:
            for n in p["nodes"]:
                if n["app_data"]["ui_data"]["label"] == label:
                    return n["parameters"]["script"]
        raise KeyError(label)

    def run_bash(self, script, **extra):
        p = subprocess.run(["bash", "-c", script], capture_output=True, env=dict(self.env, **extra))
        self.assertEqual(p.returncode, 0, p.stderr.decode())
        return p.stdout.decode()

    def test_embedded_init_script(self):
        script = self.pipeline_script("orchestration/PL_DAILY_RAW_ORA_SALES.json", "INIT_LOAD_DT")
        out = self.run_bash(script, LOAD_DT_PARAM="2026-12-11", PIPELINE_CODE="RAW_ORA_SALES")
        load_dt, run_id = out.split("|")
        self.assertEqual(load_dt, "2026-12-11")
        self.assertTrue(run_id.startswith("RAW_ORA_SALES-"))
        out = self.run_bash(script, LOAD_DT_PARAM="", PIPELINE_CODE="X")      # 비우면 오늘
        self.assertRegex(out.split("|")[0], r"^\d{4}-\d{2}-\d{2}$")
        bad = subprocess.run(["bash", "-c", script], capture_output=True,
                             env=dict(self.env, LOAD_DT_PARAM="2026/12/11", PIPELINE_CODE="X"))
        self.assertNotEqual(bad.returncode, 0)

    def test_embedded_prepare_and_list_scripts(self):
        rel = "orchestration/PL_DAILY_RAW_ORA_SALES.json"
        items = self.run_bash(self.pipeline_script(rel, "LIST_TARGETS"))
        out = self.run_bash(self.pipeline_script(rel, "PREPARE_TARGET"), ITEM=items.split(";")[0], LOAD_DT="2026-12-11")
        self.assertTrue(out.startswith("(UPD_DTM > TO_TIMESTAMP("), out)

    def test_embedded_bronze_ddl_script(self):
        State.sql.clear()
        self.run_bash(self.pipeline_script("orchestration/PL_DAILY_MASTER.json", "ENSURE_BRONZE_DDL"))
        self.assertEqual(len(State.sql), 2)
        self.assertTrue(State.sql[0].startswith("CREATE SCHEMA IF NOT EXISTS iceberg_data.bronze"))
        self.assertIn("partitioning = ARRAY['order_ym']", State.sql[1])

    def test_item_validation(self):
        with self.assertRaises(ValueError):
            dsops.decode_item("a|b")
        with self.assertRaises(ValueError):
            dsops.encode_item({f: "x;y" for f in dsops.ITEM_FIELDS})
        self.assertEqual(dsops.watermark_literal("mssql", "2026-01-01 00:00:00.000"),
                         "CONVERT(DATETIME2, '2026-01-01 00:00:00.000', 121)")
        self.assertEqual(dsops.watermark_literal("oracle", "12345"), "12345")


if __name__ == "__main__":
    unittest.main()
