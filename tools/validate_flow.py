"""DataStage 플로우 / Orchestration Pipeline JSON 검증.

python tools/validate_flow.py                    # datastage/, orchestration/ 전체
python tools/validate_flow.py datastage/raw/X.json

검사 항목
1. pipeline-flow v3 공식 스키마 (tools/schemas, jsonschema 패키지가 있을 때만)
2. 참조 무결성: 노드/포트 ID 중복, 링크가 가리키는 노드·포트·스키마·서브 파이프라인 존재 여부
3. 화면 배치: 모든 노드에 label, x_pos, y_pos
4. DataStage 파라미터: '#NAME#' / '#PS.NAME#' 가 로컬 파라미터·파라미터 셋에 선언됐는지
5. 파이프라인 식: 'tasks.<노드 이름>' 이 실제 노드 이름(label)인지
6. Bash 노드 스크립트 문법 (bash -n, bash 가 있을 때만)
"""
import glob
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCHEMA_DIR = os.path.join(ROOT, "tools", "schemas")
PARAM_RE = re.compile(r"#([A-Za-z_][\w]*)(?:\.([A-Za-z_][\w]*))?#")
TASK_RE = re.compile(r"\btasks\.([A-Za-z_][\w]*)")


def schema_validator():
    try:
        from jsonschema import Draft4Validator
        from referencing import Registry, Resource
        from referencing.jsonschema import DRAFT4
    except ImportError:
        return None
    resources, main = [], None
    for f in glob.glob(os.path.join(SCHEMA_DIR, "*.json")):
        with open(f, encoding="utf-8") as fh:
            s = json.load(fh)
        res = Resource.from_contents(s, default_specification=DRAFT4)
        sid = s["id"]
        resources += [(sid, res), (sid.replace("https://", "http://"), res)]
        if f.endswith("pipeline-flow-v3-schema.json"):
            main = s
    return Draft4Validator(main, registry=Registry().with_resources(resources))


def walk_strings(obj, path=""):
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield from walk_strings(v, f"{path}.{k}")
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            yield from walk_strings(v, f"{path}[{i}]")
    elif isinstance(obj, str):
        yield path, obj


def check_doc(doc, validator):
    errs, warns = [], []
    if validator:
        for e in sorted(validator.iter_errors(doc), key=lambda e: list(e.path)):
            errs.append(f"스키마: /{'/'.join(map(str, e.path))}: {e.message[:200]}")

    schema_ids = {s["id"] for s in doc.get("schemas", [])}
    pipeline_ids = {p["id"] for p in doc.get("pipelines", [])}
    if doc.get("primary_pipeline") not in pipeline_ids:
        errs.append("primary_pipeline 이 pipelines 에 없음")
    labels = set()

    for p in doc.get("pipelines", []):
        nodes = {}
        for n in p.get("nodes", []):
            if n["id"] in nodes:
                errs.append(f"노드 ID 중복: {n['id']}")
            nodes[n["id"]] = n
            ui = (n.get("app_data") or {}).get("ui_data") or {}
            for k in ("label", "x_pos", "y_pos"):
                if k not in ui:
                    errs.append(f"노드 {n['id']} 에 ui_data.{k} 없음")
            labels.add(ui.get("label"))
            if n.get("type") == "super_node" and n["subflow_ref"]["pipeline_id_ref"] not in pipeline_ids:
                errs.append(f"{ui.get('label')}: 서브 파이프라인 없음")
        for n in nodes.values():
            label = n["app_data"]["ui_data"].get("label")
            port_ids = [pt["id"] for pt in n.get("inputs", []) + n.get("outputs", [])]
            if len(port_ids) != len(set(port_ids)):
                errs.append(f"{label}: 포트 ID 중복")
            for pt in n.get("inputs", []) + n.get("outputs", []):
                if pt.get("schema_ref") and pt["schema_ref"] not in schema_ids:
                    errs.append(f"{label}: schema_ref 없음 {pt['schema_ref']}")
                for lk in pt.get("links", []):
                    src = nodes.get(lk["node_id_ref"])
                    if not src:
                        errs.append(f"{label}: 링크가 없는 노드를 가리킴 {lk['node_id_ref']}")
                        continue
                    if lk.get("port_id_ref") and lk["port_id_ref"] not in [o["id"] for o in src.get("outputs", [])]:
                        errs.append(f"{label}: 링크가 없는 포트를 가리킴 {lk['port_id_ref']}")

    # DataStage 파라미터 선언 여부
    declared, paramsets = set(), {ps["name"] for ps in doc.get("external_paramsets", [])}
    for p in doc.get("pipelines", []):
        for lp in (p.get("parameters") or {}).get("local_parameters", []):
            declared.add(lp["name"])
    for path, s in walk_strings(doc.get("pipelines", [])):
        if ".comments" in path or ".description" in path:
            continue
        for a, b in PARAM_RE.findall(s):
            if b and a not in paramsets:
                errs.append(f"파라미터 셋 미선언: #{a}.{b}# ({path})")
            elif not b and a not in declared and a not in paramsets:
                errs.append(f"로컬 파라미터 미선언: #{a}# ({path})")

    # 파이프라인 식의 tasks.<이름>
    for path, s in walk_strings(doc.get("pipelines", [])):
        if not (path.endswith(".condition") or ".env_variables." in path or ".job_parameters." in path
                or ".variables." in path or path.endswith(".over")):
            continue
        for name in TASK_RE.findall(s):
            if name not in labels:
                errs.append(f"식이 없는 노드를 참조: tasks.{name} ({path})")

    # Bash 문법
    if shutil.which("bash"):
        for p in doc.get("pipelines", []):
            for n in p.get("nodes", []):
                script = (n.get("parameters") or {}).get("script")
                if not script:
                    continue
                with tempfile.NamedTemporaryFile("w", suffix=".sh", delete=False, encoding="utf-8") as tf:
                    tf.write(script)
                r = subprocess.run(["bash", "-n", tf.name], capture_output=True, text=True)
                os.unlink(tf.name)
                if r.returncode:
                    errs.append(f"{n['app_data']['ui_data']['label']}: bash 문법 오류 {r.stderr.strip()[:200]}")
    return errs, warns


def main(argv):
    files = argv or sorted(glob.glob(os.path.join(ROOT, "datastage", "**", "*.json"), recursive=True)
                           + glob.glob(os.path.join(ROOT, "orchestration", "**", "*.json"), recursive=True))
    validator = schema_validator()
    if not validator:
        print("참고: jsonschema 패키지가 없어 공식 스키마 검사는 건너뜁니다 (pip install jsonschema)")
    total = 0
    for f in files:
        with open(f, encoding="utf-8") as fh:
            doc = json.load(fh)
        errs, _ = check_doc(doc, validator)
        rel = os.path.relpath(f, ROOT)
        print(("OK   " if not errs else "FAIL ") + rel)
        for e in errs:
            print("     - " + e)
        total += len(errs)
    print(f"{len(files)}개 파일, 오류 {total}개")
    return 1 if total else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
