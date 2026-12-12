"""샘플 JSON 검증 — 생성기 결과와 일치하는지, 검증기가 실제로 오류를 잡는지.

python -m unittest discover -s tests -v
"""
import copy
import glob
import importlib.util
import json
import os
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load(rel):
    spec = importlib.util.spec_from_file_location(os.path.basename(rel)[:-3], os.path.join(ROOT, rel))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


vf = load("tools/validate_flow.py")
VALIDATOR = vf.schema_validator()


def txt(rel):
    with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
        return f.read()


def doc(rel):
    return json.loads(txt(rel))


def node(d, label, pipeline=0):
    return next(n for n in d["pipelines"][pipeline]["nodes"] if n["app_data"]["ui_data"]["label"] == label)


class SamplesTest(unittest.TestCase):
    def test_generated_files_are_current(self):
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "build_samples.py"), "--check"],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stdout)

    def test_all_samples_valid(self):
        self.assertIsNotNone(VALIDATOR, "jsonschema 가 없으면 이 테스트 환경에서는 설치 필요")
        files = glob.glob(os.path.join(ROOT, "datastage", "**", "*.json"), recursive=True) + \
            glob.glob(os.path.join(ROOT, "orchestration", "*.json"))
        self.assertEqual(len(files), 6)
        for f in files:
            errs, _ = vf.check_doc(doc(os.path.relpath(f, ROOT)), VALIDATOR)
            self.assertEqual(errs, [], f)

    def test_check_json_passes(self):
        r = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "check_json.py")], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stdout)

    # --- 검증기가 실제로 잡는지 (일부러 망가뜨리기) ---
    def errors_after(self, rel, mutate):
        d = copy.deepcopy(doc(rel))
        mutate(d)
        return vf.check_doc(d, VALIDATOR)[0]

    def test_detects_broken_link(self):
        def m(d):
            node(d, "JOIN_ORDER_CUST")["inputs"][0]["links"][0]["node_id_ref"] = "nope"
        self.assertTrue(any("없는 노드" in e for e in self.errors_after("datastage/bronze/DS_BRZ_SALES_ORDER.json", m)))

    def test_detects_undeclared_param(self):
        def m(d):
            node(d, "SRC_ORACLE")["connection"]["properties"]["select_statement"] += " AND x = '#NOT_DECLARED#'"
        self.assertTrue(any("NOT_DECLARED" in e for e in self.errors_after("datastage/raw/DS_RAW_ORA_GENERIC.json", m)))

    def test_detects_undeclared_paramset(self):
        def m(d):
            d["external_paramsets"] = []
        self.assertTrue(any("파라미터 셋 미선언" in e
                            for e in self.errors_after("datastage/raw/DS_RAW_ORA_GENERIC.json", m)))

    def test_detects_schema_violation(self):
        def m(d):
            del d["pipelines"][0]["runtime_ref"]
            node(d, "XFM_ADD_AUDIT")["unknown_key"] = 1
        errs = self.errors_after("datastage/raw/DS_RAW_ORA_GENERIC.json", m)
        self.assertTrue(any("runtime_ref" in e for e in errs), errs)

    def test_detects_bad_task_reference(self):
        def m(d):
            body = d["pipelines"][1]
            n = next(x for x in body["nodes"] if x["app_data"]["ui_data"]["label"] == "RUN_DS_RAW")
            n["parameters"]["job_parameters"]["WHERE_COND"] = "tasks.PREPARE.results.standard_output"
        self.assertTrue(any("tasks.PREPARE" in e
                            for e in self.errors_after("orchestration/PL_DAILY_RAW_ORA_SALES.json", m)))

    def test_detects_bash_syntax_error(self):
        def m(d):
            node(d, "INIT_LOAD_DT")["parameters"]["script"] += "\nif then fi\n"
        self.assertTrue(any("bash 문법" in e for e in self.errors_after("orchestration/PL_DAILY_MASTER.json", m)))

    # --- 내용 점검 ---
    def test_embedded_dsops_matches_source(self):
        src = txt("scripts/dsops.py").rstrip()
        d = doc("orchestration/PL_DAILY_RAW_VEEVA.json")
        script = next(n for n in d["pipelines"][1]["nodes"]
                      if n["app_data"]["ui_data"]["label"] == "EXTRACT_VAULT")["parameters"]["script"]
        embedded = script.split("<<'DSOPS_PY'\n", 1)[1].rsplit("\nDSOPS_PY", 1)[0]
        self.assertEqual(embedded, src)

    def test_bronze_ddl_script_runs_each_statement(self):
        d = doc("orchestration/PL_DAILY_MASTER.json")
        script = node(d, "ENSURE_BRONZE_DDL")["parameters"]["script"]
        self.assertEqual(script.count('run_sql "$(cat'), 2)
        self.assertIn("CREATE TABLE IF NOT EXISTS iceberg_data.bronze.sales_order", script)

    def test_bronze_output_columns_match_ddl(self):
        ddl = txt("ddl/bronze/sales_order.sql")
        body = ddl.split("sales_order (", 1)[1].split("\n)", 1)[0]
        ddl_cols = [ln.strip().split()[0] for ln in body.splitlines() if ln.strip() and not ln.strip().startswith("--")]
        d = doc("datastage/bronze/DS_BRZ_SALES_ORDER.json")
        brz = next(s for s in d["schemas"] if s["name"] == "brz")
        self.assertEqual([f["name"] for f in brz["fields"]], ddl_cols)
        self.assertTrue(all(f["app_data"].get("derivation") for f in brz["fields"]))

    def test_raw_audit_columns_match_control_ddl(self):
        sql = txt("control/ctl_ingest_target.sql")
        for col in ("_load_dt date", "_load_ts timestamp", "_src_system varchar"):
            self.assertIn(col, sql)
        d = doc("datastage/raw/DS_RAW_ORA_GENERIC.json")
        tgt = next(s for s in d["schemas"] if s["name"] == "rcp_tgt")
        self.assertEqual([f["name"] for f in tgt["fields"]], ["_load_dt", "_load_ts", "_src_system"])

    def test_item_field_positions_match_dsops(self):
        dsops = load("scripts/dsops.py")
        bs = load("tools/build_samples.py")
        self.assertEqual([k for k, _ in sorted(bs.ITEM.items(), key=lambda kv: kv[1])], dsops.ITEM_FIELDS)


if __name__ == "__main__":
    unittest.main()
