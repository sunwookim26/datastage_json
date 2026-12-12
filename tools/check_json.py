"""저장소의 JSON 파일 검사 (커밋 전에 실행).

python tools/check_json.py            # 저장소 전체
python tools/check_json.py datastage  # 특정 폴더만

검사 항목
1. JSON 문법 오류
2. 비밀값으로 보이는 키에 값이 들어 있는지 (password, secret, apikey, token ...)
3. 파일명과 에셋 이름 불일치 (이름 필드를 찾을 수 있는 경우만, 경고)
"""
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SKIP_DIRS = {".git", "node_modules", "__pycache__"}

SECRET_KEY = re.compile(r"(password|passwd|pwd|secret|api[_-]?key|apikey|token|private[_-]?key|access[_-]?key)",
                        re.IGNORECASE)
# 값이 비었거나 파라미터 참조면 괜찮음
#   DataStage "#PS_ORA.PASSWORD#", 파이프라인 식 "param_sets.PS_X.PASSWORD" / "params.X" / "vars.X",
#   "{{ ... }}", "$PARAM", 마스킹 "****", 자리표시 "<...>"
SAFE_VALUE = re.compile(r"^\s*$|^#.*#$|^\{\{.*\}\}$|^\$\{?[\w.]+\}?$|^\*+$|^<.*>$"
                        r"|^(param_sets|params|vars)\.[\w.]+$")


def iter_json_files(base):
    for dirpath, dirnames, filenames in os.walk(base):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
        for fn in filenames:
            if fn.lower().endswith(".json"):
                yield os.path.join(dirpath, fn)


def find_secrets(obj, path="$"):
    hits = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            p = f"{path}.{k}"
            if SECRET_KEY.search(str(k)) and isinstance(v, (str, int, float)) and not SAFE_VALUE.match(str(v)):
                hits.append(p)
            hits.extend(find_secrets(v, p))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            hits.extend(find_secrets(v, f"{path}[{i}]"))
    return hits


def asset_name(obj):
    if not isinstance(obj, dict):
        return None
    for keys in (("metadata", "name"), ("name",), ("entity", "name"), ("app_data", "ui_data", "name"),
                 ("parameter_set", "name")):
        cur = obj
        for k in keys:
            cur = cur.get(k) if isinstance(cur, dict) else None
        if isinstance(cur, str) and cur:
            return cur
    return None


def main(argv):
    base = os.path.join(ROOT, argv[0]) if argv else ROOT
    errors, warnings, count = [], [], 0
    for f in iter_json_files(base):
        count += 1
        rel = os.path.relpath(f, ROOT)
        try:
            with open(f, encoding="utf-8") as fh:
                obj = json.load(fh)
        except (ValueError, UnicodeDecodeError) as e:
            errors.append(f"[문법] {rel}: {e}")
            continue
        for p in find_secrets(obj):
            errors.append(f"[비밀값] {rel}: {p} 에 값이 들어 있음 → 비우거나 파라미터 참조로 바꾸세요")
        name = asset_name(obj)
        stem = os.path.splitext(os.path.basename(f))[0]
        if name and name != stem and not rel.startswith("templates"):
            warnings.append(f"[이름] {rel}: 에셋 이름 '{name}' ≠ 파일명 '{stem}'")

    for w in warnings:
        print("경고 " + w)
    for e in errors:
        print("오류 " + e)
    print(f"JSON {count}개 검사, 오류 {len(errors)}개, 경고 {len(warnings)}개")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
