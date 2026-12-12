"""샘플 DataStage 플로우 / Orchestration Pipeline / 파라미터 셋 JSON 생성기.

python tools/build_samples.py           # JSON 생성(덮어쓰기)
python tools/build_samples.py --check   # 저장소의 JSON 이 이 스크립트 결과와 같은지 확인

왜 손으로 JSON 을 쓰지 않고 생성하나
- 노드/포트/링크/스키마 ID 가 서로 맞물려야 해서 손으로 고치면 깨지기 쉽다.
- Bash 노드에 들어가는 운영 스크립트(scripts/dsops.py)를 한 곳에서 관리하고 자동으로 넣는다.
- 실제 환경에서 export 한 JSON 과 다른 부분(아래 '환경별 확인' 구역)만 고치면 모든 샘플에 반영된다.

ID 는 이름으로부터 uuid5 로 만들기 때문에 다시 생성해도 바뀌지 않는다 (git diff 가 깔끔함).
"""
import json
import os
import sys
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NS = uuid.UUID("0b6c1f0e-5d0a-4f43-9a52-3f0d2a9c7e11")

# =================================================================================
# 환경별 확인 구역 — 실제 화면에서 만든 플로우/파이프라인을 export 해서 비교 후 수정
# =================================================================================
SCHEMA_URL = "https://api.dataplatform.ibm.com/schemas/common-pipeline/pipeline-flow/pipeline-flow-v3-schema.json"
DS_RUNTIME = {"id": "pxOsh", "name": "pxOsh"}                     # DataStage 병렬 엔진 런타임
PIPE_RUNTIME = {"id": "orchestration", "name": "orchestration-pipelines"}

# DataStage 노드 op (커넥터/스테이지 타입 식별자)
DS_OP = {
    "oracle": "oracle",                           # Oracle 커넥터
    "presto": "watsonx_data_presto",              # IBM watsonx.data Presto 커넥터 (Iceberg 쓰기)
    "cos": "cloud_object_storage",                # IBM Cloud Object Storage 커넥터
    "join": "PxJoin",
    "transformer": "CTransformerStage",
    "peek": "PxPeek",
    "row_generator": "PxRowGenerator",
}
# Orchestration Pipeline 노드 op ('run-bash-script' 는 SDK 문서에서 확인된 ID, 나머지는 같은 규칙으로 추정)
PIPE_OP = {
    "bash": "run-bash-script",
    "ds_job": "run-datastage-job",
    "pipeline_job": "run-pipeline-job",
    "set_vars": "set-user-variables",
    "wait_any": "wait-for-any-result",
    "wait_all": "wait-for-all-results",
}
LOOP_SEQ, LOOP_PAR = "loop-in-sequence", "loop-in-parallel"


# 파이프라인 식(CEL) 참조 문법
def P_VAR(n):            # 사용자 변수 (SDK 문서: vars.<name>)
    return f"vars.{n}"


def P_PARAM(n):          # 파이프라인 파라미터
    return f"params.{n}"


def P_PS(ps, n):         # 파라미터 셋 값
    return f"param_sets.{ps}.{n}"


def P_OUT(node):         # Bash 노드 표준 출력
    return f"tasks.{node}.results.standard_output"


def P_STATUS(node):      # 노드 실행 상태
    return f"tasks.{node}.status"


P_ITEM = "item"          # 루프 현재 항목 변수


def P_ITEM_FIELD(i):     # 항목 'a|b|c' 의 i 번째 필드 (split 은 Expression Builder 문서에서 확인)
    return f"{P_ITEM}.split('|')[{i}]"


OK = "'Completed'"
DS_JOB_NAME = "{flow}.DataStage job"            # 플로우에서 만든 기본 Job 이름
PIPE_JOB_NAME = "{pipeline}.job"                 # 파이프라인 Job 이름 (팀 규칙에 맞게)

# 원천 접속(커넥션 자산 이름) — 실제 커넥션 자산 이름으로 교체
CONN = {"oracle_sales": "CONN_ORA_SALES", "presto": "CONN_WXD_PRESTO", "cos": "CONN_COS_LANDING"}

# dsops.py 항목 필드 순서 (scripts/dsops.py ITEM_FIELDS 와 같아야 함)
ITEM = {"ctl_id": 0, "src_kind": 1, "src_dbms": 2, "src_schema": 3, "src_object": 4,
        "tgt_schema": 5, "tgt_table": 6, "load_type": 7, "incr_column": 8}


# =================================================================================
# 공통 도우미
# =================================================================================
def uid(*parts):
    return str(uuid.uuid5(NS, "/".join(parts)))


def ui(label, x, y, desc=""):
    d = {"label": label, "x_pos": x, "y_pos": y}
    if desc:
        d["description"] = desc
    return {"ui_data": d}


def comment(doc, cid, x, y, w, h, text, nodes=()):
    return {"id": uid(doc, "comment", cid), "x_pos": x, "y_pos": y, "width": w, "height": h,
            "content": text, "content_type": "markdown",
            "associated_id_refs": [{"node_ref": uid(doc, n)} for n in nodes]}


def fld(name, odbc, length=None, scale=None, nullable=True, key=False, derivation=None, desc=None):
    """DataStage 링크 컬럼. odbc 는 DataStage 의 SQL 타입 (VARCHAR, DECIMAL, TIMESTAMP ...)."""
    tmap = {"VARCHAR": "string", "CHAR": "string", "DECIMAL": "decimal", "INTEGER": "integer",
            "BIGINT": "integer", "DOUBLE": "double", "DATE": "date", "TIMESTAMP": "timestamp"}
    meta = {}
    if odbc == "DECIMAL":
        meta.update(decimal_precision=length, decimal_scale=scale or 0)
    elif length:
        meta["max_length"] = length
    if key:
        meta["is_key"] = True
    if desc:
        meta["description"] = desc
    f = {"name": name, "type": tmap[odbc], "nullable": nullable, "metadata": meta, "app_data": {"odbc_type": odbc}}
    if derivation:
        f["app_data"]["derivation"] = derivation
    return f


def record(doc, sid, fields):
    """링크 스키마. RCP 링크는 원천 컬럼을 런타임에 전파하므로 '추가로 만드는 컬럼'만 적는다."""
    return {"id": uid(doc, "schema", sid), "name": sid, "fields": fields}


def out_port(doc, node, link, schema=None):
    p = {"id": uid(doc, node, "out", link), "app_data": {"ui_data": {"label": link}}}
    if schema:
        p["schema_ref"] = uid(doc, "schema", schema)
    return p


def in_port(doc, node, link, src, schema=None, params=None):
    lk = {"id": uid(doc, "link", link), "node_id_ref": uid(doc, src), "port_id_ref": uid(doc, src, "out", link),
          "link_name": link}
    if params:
        lk["parameters"] = params
    p = {"id": uid(doc, node, "in", link), "links": [lk], "app_data": {"ui_data": {"label": link}}}
    if schema:
        p["schema_ref"] = uid(doc, "schema", schema)
    return p


def flow_doc(name, desc, nodes, schemas, local_params, paramsets, comments, runtime):
    return {
        "doc_type": "pipeline",
        "version": "3.0",
        "json_schema": SCHEMA_URL,
        "id": uid(name),
        "primary_pipeline": uid(name, "main"),
        "pipelines": [{
            "id": uid(name, "main"),
            "name": name,
            "runtime_ref": runtime["id"],
            "nodes": nodes,
            "parameters": {"local_parameters": local_params},
            "app_data": {"ui_data": {"comments": comments}},
        }],
        "schemas": schemas,
        "runtimes": [runtime],
        "external_paramsets": [{"name": ps, "ref": f"<{ps} 자산 ID>"} for ps in paramsets],
        "app_data": {"ui_data": {"name": name, "description": desc}},
    }


def lparam(name, typ, value, desc):
    return {"name": name, "type": typ, "value": value, "description": desc}


# =================================================================================
# DataStage 플로우 ① RAW - DBMS 범용 (테이블 하나를 파라미터로 받아 Iceberg 에 적재)
# =================================================================================
AUDIT_FIELDS = [
    fld("_load_dt", "DATE", nullable=False, derivation="StringToDate('#LOAD_DT#', \"%yyyy-%mm-%dd\")",
        desc="적재 기준일(파티션)"),
    fld("_load_ts", "TIMESTAMP", nullable=False, derivation="CurrentTimestamp()", desc="적재 시각"),
    fld("_src_system", "VARCHAR", 30, nullable=False, derivation="'#SRC_SYSTEM#'", desc="원천 시스템 코드"),
]


def ds_raw_dbms():
    n = "DS_RAW_ORA_GENERIC"
    nodes = [
        {
            "id": uid(n, "src"), "type": "binding", "op": DS_OP["oracle"],
            "app_data": ui("SRC_ORACLE", 60, 160, "원천 테이블 1개를 SELECT. 컬럼은 RCP 로 런타임에 전파"),
            "outputs": [out_port(n, "src", "Lnk_Src", "rcp_src")],
            "connection": {"ref": CONN["oracle_sales"], "properties": {
                "read_mode": "select",
                "select_statement": "SELECT * FROM #SRC_SCHEMA#.#SRC_TABLE# WHERE #WHERE_COND#",
                "array_size": 5000,
                "prefetch_row_count": 5000,
            }},
            "parameters": {"runtime_column_propagation": True},
        },
        {
            "id": uid(n, "xfm"), "type": "execution_node", "op": DS_OP["transformer"],
            "app_data": ui("XFM_ADD_AUDIT", 320, 160, "원천 컬럼은 그대로 통과(RCP), 감사 컬럼 3개만 추가"),
            "inputs": [in_port(n, "xfm", "Lnk_Src", "src", "rcp_src")],
            "outputs": [out_port(n, "xfm", "Lnk_Tgt", "rcp_tgt")],
            "parameters": {"runtime_column_propagation": True},
            "runtime_ref": DS_RUNTIME["id"],
        },
        {
            "id": uid(n, "tgt"), "type": "binding", "op": DS_OP["presto"],
            "app_data": ui("TGT_ICEBERG_RAW", 580, 160,
                           "Iceberg 테이블은 파이프라인 prepare 단계에서 DDL 로 미리 생성됨 → 여기서는 append 만"),
            "inputs": [in_port(n, "tgt", "Lnk_Tgt", "xfm", "rcp_tgt")],
            "connection": {"ref": CONN["presto"], "properties": {
                "catalog_name": "#PS_ICEBERG.CATALOG#",
                "schema_name": "#TGT_SCHEMA#",
                "table_name": "#TGT_TABLE#",
                "write_mode": "insert",
                "table_action": "append",
                "batch_size": 10000,
            }},
            "parameters": {"runtime_column_propagation": True},
        },
    ]
    schemas = [
        record(n, "rcp_src", []),
        record(n, "rcp_tgt", AUDIT_FIELDS),
    ]
    params = [
        lparam("SRC_SCHEMA", "string", "", "원천 스키마 (파이프라인이 제어 테이블 값으로 전달)"),
        lparam("SRC_TABLE", "string", "", "원천 테이블"),
        lparam("WHERE_COND", "string", "1=1", "추출 조건 (증분 기준은 파이프라인 prepare 가 계산)"),
        lparam("TGT_SCHEMA", "string", "raw", "타겟 스키마"),
        lparam("TGT_TABLE", "string", "", "타겟 테이블"),
        lparam("LOAD_DT", "string", "", "적재 기준일 YYYY-MM-DD"),
        lparam("SRC_SYSTEM", "string", "", "원천 시스템 코드"),
    ]
    comments = [comment(n, "c1", 40, 20, 620, 110,
                        "**RAW 범용 적재 (DBMS)**\n"
                        "- 테이블마다 플로우를 만들지 않고 이 플로우 1개를 파라미터로 재사용\n"
                        "- 컬럼 타입은 미리 만든 Iceberg DDL(type_converting) 기준 → 커넥터가 타입을 추측하지 않음\n"
                        "- MS SQL/Db2 원천은 SRC 노드만 바꾼 DS_RAW_MSS_GENERIC 등을 따로 둔다",
                        ["src", "xfm", "tgt"])]
    return n, "datastage/raw", flow_doc(n, "원천 DBMS 테이블 1개 → Iceberg raw (파라미터 기반 범용 플로우)",
                                        nodes, schemas, params, ["PS_ICEBERG"], comments, DS_RUNTIME)


# =================================================================================
# DataStage 플로우 ② RAW - Veeva (Object Storage 의 CSV → Iceberg)
# =================================================================================
def ds_raw_veeva():
    n = "DS_RAW_VEEVA_GENERIC"
    nodes = [
        {
            "id": uid(n, "src"), "type": "binding", "op": DS_OP["cos"],
            "app_data": ui("SRC_COS_CSV", 60, 160, "파이프라인 extract 단계가 올린 CSV (헤더 = Vault 필드명)"),
            "outputs": [out_port(n, "src", "Lnk_Src", "rcp_src")],
            "connection": {"ref": CONN["cos"], "properties": {
                "bucket": "#PS_COS.BUCKET#",
                "file_name": "#FILE_KEY#",
                "file_format": "csv",
                "first_line_header": True,
                "infer_schema": True,
                "encoding": "UTF-8",
                "quote_character": "double_quote",
            }},
            "parameters": {"runtime_column_propagation": True},
        },
        {
            "id": uid(n, "xfm"), "type": "execution_node", "op": DS_OP["transformer"],
            "app_data": ui("XFM_ADD_AUDIT", 320, 160, "Vault 필드는 그대로(문자열), 감사 컬럼만 추가"),
            "inputs": [in_port(n, "xfm", "Lnk_Src", "src", "rcp_src")],
            "outputs": [out_port(n, "xfm", "Lnk_Tgt", "rcp_tgt")],
            "parameters": {"runtime_column_propagation": True},
            "runtime_ref": DS_RUNTIME["id"],
        },
        {
            "id": uid(n, "tgt"), "type": "binding", "op": DS_OP["presto"],
            "app_data": ui("TGT_ICEBERG_RAW", 580, 160, "append (테이블은 prepare 단계에서 생성)"),
            "inputs": [in_port(n, "tgt", "Lnk_Tgt", "xfm", "rcp_tgt")],
            "connection": {"ref": CONN["presto"], "properties": {
                "catalog_name": "#PS_ICEBERG.CATALOG#",
                "schema_name": "#TGT_SCHEMA#",
                "table_name": "#TGT_TABLE#",
                "write_mode": "insert",
                "table_action": "append",
            }},
            "parameters": {"runtime_column_propagation": True},
        },
    ]
    schemas = [record(n, "rcp_src", []), record(n, "rcp_tgt", AUDIT_FIELDS)]
    params = [
        lparam("FILE_KEY", "string", "", "Object Storage 객체 키 (extract 단계 출력)"),
        lparam("TGT_SCHEMA", "string", "raw", "타겟 스키마"),
        lparam("TGT_TABLE", "string", "", "타겟 테이블"),
        lparam("LOAD_DT", "string", "", "적재 기준일 YYYY-MM-DD"),
        lparam("SRC_SYSTEM", "string", "VEEVA", "원천 시스템 코드"),
    ]
    comments = [comment(n, "c1", 40, 20, 620, 110,
                        "**RAW 범용 적재 (Veeva Vault)**\n"
                        "- API 호출(인증·페이지 반복·재시도)은 파이프라인 Bash 노드에서 처리하고 CSV 로 남긴다\n"
                        "- DataStage 는 파일 → Iceberg 적재만 담당 (API 재호출 없이 재적재 가능)\n"
                        "- raw 에서는 Vault 값을 문자열 그대로 보관, 타입 변환은 bronze 에서",
                        ["src", "xfm", "tgt"])]
    return n, "datastage/raw", flow_doc(n, "Object Storage 의 Veeva 추출 CSV → Iceberg raw (범용)",
                                        nodes, schemas, params, ["PS_ICEBERG", "PS_COS"], comments, DS_RUNTIME)


# =================================================================================
# DataStage 플로우 ③ BRONZE - raw 2개 조인 → bronze 1개
# =================================================================================
def ds_brz_sales_order():
    n = "DS_BRZ_SALES_ORDER"
    raw = "#PS_ICEBERG.CATALOG#.#PS_ICEBERG.RAW_SCHEMA#"
    order_fields = [
        fld("order_id", "DECIMAL", 12, 0, nullable=False, key=True),
        fld("order_no", "VARCHAR", 50),
        fld("cust_id", "DECIMAL", 10, 0),
        fld("order_amt", "DECIMAL", 18, 2),
        fld("order_stat", "VARCHAR", 10),
        fld("order_dtm", "TIMESTAMP"),
    ]
    cust_fields = [
        fld("cust_id", "DECIMAL", 10, 0, nullable=False, key=True),
        fld("cust_nm", "VARCHAR", 200),
        fld("cust_grade", "VARCHAR", 10),
        fld("region_cd", "VARCHAR", 10),
        fld("cust_exists", "CHAR", 1, desc="조인 성공 판별용 상수 'Y'"),
    ]
    joined = [f for f in order_fields] + [f for f in cust_fields if f["name"] != "cust_id"]
    joined = [dict(f, nullable=True if f["name"] in ("cust_nm", "cust_grade", "region_cd", "cust_exists")
                   else f["nullable"]) for f in joined]
    L = "Lnk_Join"
    out_fields = [
        fld("order_id", "DECIMAL", 12, 0, nullable=False, key=True, derivation=f"{L}.order_id"),
        fld("order_no", "VARCHAR", 50, derivation=f"Trim({L}.order_no)"),
        fld("order_dtm", "TIMESTAMP", derivation=f"{L}.order_dtm"),
        fld("order_ym", "VARCHAR", 6, derivation=f"TimestampToString({L}.order_dtm, \"%yyyy%mm\")"),
        fld("order_amt", "DECIMAL", 18, 2, nullable=False,
            derivation=f"If IsNull({L}.order_amt) Then 0 Else {L}.order_amt"),
        fld("order_stat", "VARCHAR", 10, derivation=f"Upcase(Trim({L}.order_stat))"),
        fld("cust_id", "DECIMAL", 10, 0, derivation=f"{L}.cust_id"),
        fld("cust_nm", "VARCHAR", 200, derivation=f"If IsNull({L}.cust_nm) Then SetNull() Else Trim({L}.cust_nm)"),
        fld("cust_grade", "VARCHAR", 10, nullable=False,
            derivation=f"If IsNull({L}.cust_grade) Then 'UNKNOWN' Else Upcase({L}.cust_grade)"),
        fld("region_cd", "VARCHAR", 10, derivation=f"{L}.region_cd"),
        fld("cust_match_yn", "CHAR", 1, nullable=False, derivation=f"If IsNull({L}.cust_exists) Then 'N' Else 'Y'"),
        fld("_src_load_dt", "DATE", nullable=False, derivation="StringToDate('#LOAD_DT#', \"%yyyy-%mm-%dd\")"),
        fld("_brz_load_ts", "TIMESTAMP", nullable=False, derivation="CurrentTimestamp()"),
    ]
    reject_fields = [dict(f, app_data={"odbc_type": f["app_data"]["odbc_type"], "derivation": f"{L}.{f['name']}"})
                     for f in joined]
    hash_on_cust = {"partitioning": {"type": "hash", "keys": ["cust_id"], "perform_sort": True}}
    nodes = [
        {
            "id": uid(n, "src_order"), "type": "binding", "op": DS_OP["presto"],
            "app_data": ui("SRC_RAW_ORDER", 60, 100, "당일 적재분 주문"),
            "outputs": [out_port(n, "src_order", "Lnk_Order", "order")],
            "connection": {"ref": CONN["presto"], "properties": {
                "read_mode": "select",
                "select_statement": (
                    "SELECT order_id, order_no, cust_id, order_amt, order_stat, order_dtm "
                    f"FROM {raw}.ora_sales__tb_order WHERE _load_dt = DATE '#LOAD_DT#'"),
            }},
            "parameters": {"runtime_column_propagation": False},
        },
        {
            "id": uid(n, "src_cust"), "type": "binding", "op": DS_OP["presto"],
            "app_data": ui("SRC_RAW_CUSTOMER", 60, 300, "기준일 이전 최신 스냅샷 고객 (FULL 적재 테이블)"),
            "outputs": [out_port(n, "src_cust", "Lnk_Cust", "cust")],
            "connection": {"ref": CONN["presto"], "properties": {
                "read_mode": "select",
                "select_statement": (
                    "SELECT cust_id, cust_nm, cust_grade, region_cd, 'Y' AS cust_exists "
                    f"FROM {raw}.ora_sales__tb_customer "
                    f"WHERE _load_dt = (SELECT max(_load_dt) FROM {raw}.ora_sales__tb_customer "
                    "WHERE _load_dt <= DATE '#LOAD_DT#')"),
            }},
            "parameters": {"runtime_column_propagation": False},
        },
        {
            "id": uid(n, "join"), "type": "execution_node", "op": DS_OP["join"],
            "app_data": ui("JOIN_ORDER_CUST", 320, 200, "주문 기준 left outer join (고객 없는 주문도 유지)"),
            "inputs": [in_port(n, "join", "Lnk_Order", "src_order", "order", hash_on_cust),
                       in_port(n, "join", "Lnk_Cust", "src_cust", "cust", hash_on_cust)],
            "outputs": [out_port(n, "join", L, "joined")],
            "parameters": {
                "operator": "leftouterjoin",
                "key_properties": [{"key": "cust_id"}],
                "inputlink_ordering_list": [{"link_label": "Left", "link_name": "Lnk_Order"},
                                            {"link_label": "Right", "link_name": "Lnk_Cust"}],
                "runtime_column_propagation": False,
            },
            "runtime_ref": DS_RUNTIME["id"],
        },
        {
            "id": uid(n, "xfm"), "type": "execution_node", "op": DS_OP["transformer"],
            "app_data": ui("XFM_STANDARDIZE", 580, 200, "표준화(Trim/Upcase), 기본값, 파생 컬럼, 감사 컬럼"),
            "inputs": [in_port(n, "xfm", L, "join", "joined")],
            "outputs": [out_port(n, "xfm", "Lnk_Brz", "brz"), out_port(n, "xfm", "Lnk_Reject", "reject")],
            "parameters": {
                "runtime_column_propagation": False,
                "constraints": [
                    {"link_name": "Lnk_Brz", "expression": f"Not(IsNull({L}.order_id))"},
                    {"link_name": "Lnk_Reject", "otherwise": True},
                ],
            },
            "runtime_ref": DS_RUNTIME["id"],
        },
        {
            "id": uid(n, "tgt"), "type": "binding", "op": DS_OP["presto"],
            "app_data": ui("TGT_BRONZE_SALES_ORDER", 840, 120, "order_id 기준 MERGE → 같은 날 재실행해도 중복 없음"),
            "inputs": [in_port(n, "tgt", "Lnk_Brz", "xfm", "brz")],
            "connection": {"ref": CONN["presto"], "properties": {
                "catalog_name": "#PS_ICEBERG.CATALOG#",
                "schema_name": "#PS_ICEBERG.BRZ_SCHEMA#",
                "table_name": "sales_order",
                "write_mode": "merge",
                "key_column_names": "order_id",
                "table_action": "append",
            }},
            "parameters": {"runtime_column_propagation": False},
        },
        {
            "id": uid(n, "peek"), "type": "execution_node", "op": DS_OP["peek"],
            "app_data": ui("PEEK_REJECT", 840, 320, "order_id 가 없는 비정상 행 → 로그 확인용"),
            "inputs": [in_port(n, "peek", "Lnk_Reject", "xfm", "reject")],
            "parameters": {"all_records": True},
            "runtime_ref": DS_RUNTIME["id"],
        },
    ]
    schemas = [
        record(n, "order", order_fields),
        record(n, "cust", cust_fields),
        record(n, "joined", joined),
        record(n, "brz", out_fields),
        record(n, "reject", reject_fields),
    ]
    params = [lparam("LOAD_DT", "string", "", "처리 기준일 YYYY-MM-DD (raw _load_dt)")]
    comments = [comment(n, "c1", 40, 0, 760, 80,
                        "**BRONZE: raw 주문 + raw 고객 → bronze.sales_order**\n"
                        "- 조인 키 cust_id 로 양쪽 링크 hash 파티셔닝 + 정렬\n"
                        "- 타겟 DDL: ddl/bronze/sales_order.sql (마스터 파이프라인이 실행 전에 보장)",
                        ["src_order", "src_cust", "join", "xfm", "tgt"])]
    return n, "datastage/bronze", flow_doc(n, "raw 주문/고객 조인 → bronze.sales_order (MERGE)",
                                           nodes, schemas, params, ["PS_ICEBERG"], comments, DS_RUNTIME)


# =================================================================================
# Orchestration Pipeline 공통
# =================================================================================
def read(path):
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        return f.read()


DSOPS_SRC = read("scripts/dsops.py")


def dsops_script(args):
    """Bash 노드 스크립트: dsops.py 를 heredoc 으로 넣어 실행 (Bash 노드에 파일 마운트가 안 되므로)."""
    return ("set -euo pipefail\n"
            f"python3 - {args} <<'DSOPS_PY'\n{DSOPS_SRC.rstrip()}\nDSOPS_PY\n")


def sql_statements(text):
    """SQL 파일 → 문장 목록 (주석만 있는 조각 제외, 문자열 안의 ';' 는 쓰지 않는다는 전제)."""
    out = []
    for chunk in text.split(";"):
        lines = [ln for ln in chunk.strip().splitlines() if not ln.strip().startswith("--")]
        if "".join(lines).strip():
            out.append("\n".join(lines).strip())
    return out


def sql_file_script(path):
    """SQL 파일의 문장들을 순서대로 Presto 에 실행하는 Bash 스크립트 (dsops 는 함수로 한 번만 넣음)."""
    body = ["set -euo pipefail",
            f"run_sql() {{\npython3 - sql \"$1\" <<'DSOPS_PY'\n{DSOPS_SRC.rstrip()}\nDSOPS_PY\n}}"]
    for stmt in sql_statements(read(path)):
        body.append(f"run_sql \"$(cat <<'SQL'\n{stmt}\nSQL\n)\"")
    return "\n".join(body) + "\n"


PRESTO_ENV = {
    "PRESTO_URL": P_PS("PS_PRESTO", "URL"),
    "PRESTO_USER": P_PS("PS_PRESTO", "USER"),
    "PRESTO_PASSWORD": P_PS("PS_PRESTO", "PASSWORD"),
    "CTL_CATALOG": P_PS("PS_ICEBERG", "CATALOG"),
    "CTL_SCHEMA": P_PS("PS_ICEBERG", "META_SCHEMA"),
    "TGT_CATALOG": P_PS("PS_ICEBERG", "CATALOG"),
}
COS_ENV = {
    "COS_ENDPOINT": P_PS("PS_COS", "ENDPOINT"),
    "COS_REGION": P_PS("PS_COS", "REGION"),
    "COS_BUCKET": P_PS("PS_COS", "BUCKET"),
    "COS_ACCESS_KEY": P_PS("PS_COS", "ACCESS_KEY_ID"),
    "COS_SECRET_KEY": P_PS("PS_COS", "SECRET_ACCESS_KEY"),
    "COS_PREFIX": P_PS("PS_COS", "LANDING_PREFIX"),
}
VAULT_ENV = {
    "VAULT_DNS": P_PS("PS_VEEVA", "VAULT_DNS"),
    "VAULT_API_VERSION": P_PS("PS_VEEVA", "API_VERSION"),
    "VAULT_USER": P_PS("PS_VEEVA", "USER"),
    "VAULT_PASSWORD": P_PS("PS_VEEVA", "PASSWORD"),
    "VAULT_CLIENT_ID": P_PS("PS_VEEVA", "CLIENT_ID"),
}

INIT_SCRIPT = """set -euo pipefail
# 적재 기준일: 파라미터가 비어 있으면 오늘(KST)
LOAD_DT="${LOAD_DT_PARAM:-}"
if [ -z "$LOAD_DT" ]; then LOAD_DT="$(TZ=Asia/Seoul date +%F)"; fi
if ! echo "$LOAD_DT" | grep -Eq '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'; then
  echo "LOAD_DT 형식 오류(YYYY-MM-DD): $LOAD_DT" >&2; exit 1
fi
RUN_ID="${PIPELINE_CODE}-$(TZ=Asia/Seoul date +%Y%m%dT%H%M%S)-${RANDOM}"
echo "LOAD_DT=$LOAD_DT RUN_ID=$RUN_ID" >&2
printf '%s|%s' "$LOAD_DT" "$RUN_ID"
"""


class Pipe:
    """Orchestration Pipeline 문서 빌더 (메인 + 루프 본문 서브 파이프라인)."""

    def __init__(self, name, desc):
        self.name, self.desc = name, desc
        self.pipelines = {}
        self.order = []
        self.comments = {}

    def pipeline(self, pid):
        if pid not in self.pipelines:
            self.pipelines[pid] = []
            self.comments[pid] = []
            self.order.append(pid)
        return self.pipelines[pid]

    def node(self, pid, nid, kind, label, x, y, params, after=(), desc=""):
        """after: [(앞 노드 id, 조건식 또는 None)]"""
        nodes = self.pipeline(pid)
        n = {"id": uid(self.name, nid), "type": "execution_node", "op": PIPE_OP[kind],
             "app_data": ui(label, x, y, desc), "parameters": params,
             "outputs": [{"id": uid(self.name, nid, "out")}]}
        if after:
            links = []
            for src, cond in after:
                lk = {"id": uid(self.name, "link", src, nid), "node_id_ref": uid(self.name, src),
                      "port_id_ref": uid(self.name, src, "out")}
                if cond:
                    lk["parameters"] = {"condition": cond}
                links.append(lk)
            n["inputs"] = [{"id": uid(self.name, nid, "in"), "links": links}]
        nodes.append(n)
        return n

    def loop(self, pid, nid, label, x, y, body_pid, over, loop_type, after, parallelism=None, desc=""):
        nodes = self.pipeline(pid)
        params = {"loop_type": loop_type, "over": over, "delimiter": ";", "item_variable": P_ITEM}
        if parallelism:
            params["parallelism"] = parallelism
        n = {"id": uid(self.name, nid), "type": "super_node",
             "subflow_ref": {"pipeline_id_ref": uid(self.name, body_pid)},
             "app_data": dict(ui(label, x, y, desc)), "parameters": params,
             "inputs": [{"id": uid(self.name, nid, "in"),
                         "links": [{"id": uid(self.name, "link", s, nid), "node_id_ref": uid(self.name, s),
                                    "port_id_ref": uid(self.name, s, "out"),
                                    **({"parameters": {"condition": c}} if c else {})} for s, c in after]}],
             "outputs": [{"id": uid(self.name, nid, "out")}]}
        n["app_data"]["ui_data"]["is_expanded"] = True
        nodes.append(n)
        self.pipeline(body_pid)
        return n

    def note(self, pid, cid, x, y, w, h, text, nodes=()):
        self.comments[pid].append(comment(self.name, cid, x, y, w, h, text, nodes))

    def doc(self, pipeline_params, user_vars, paramsets):
        pipes = []
        for pid in self.order:
            p = {"id": uid(self.name, pid), "name": self.name if pid == "main" else f"{self.name}:{pid}",
                 "runtime_ref": PIPE_RUNTIME["id"], "nodes": self.pipelines[pid],
                 "app_data": {"ui_data": {"comments": self.comments[pid]}}}
            if pid == "main":
                p["parameters"] = {"pipeline_parameters": pipeline_params, "user_variables": user_vars}
            pipes.append(p)
        return {
            "doc_type": "pipeline", "version": "3.0", "json_schema": SCHEMA_URL,
            "id": uid(self.name), "primary_pipeline": uid(self.name, "main"),
            "pipelines": pipes, "runtimes": [PIPE_RUNTIME],
            "external_paramsets": [{"name": ps, "ref": f"<{ps} 자산 ID>"} for ps in paramsets],
            "app_data": {"ui_data": {"name": self.name, "description": self.desc}},
        }


def init_nodes(p, code):
    p.node("main", "INIT_LOAD_DT", "bash", "INIT_LOAD_DT", 60, 120,
           {"script": INIT_SCRIPT,
            "env_variables": {"LOAD_DT_PARAM": P_PARAM("LOAD_DT_PARAM"), "PIPELINE_CODE": f"'{code}'"}},
           desc="적재 기준일/실행 ID 결정 → 'LOAD_DT|RUN_ID' 출력")
    p.node("main", "SET_VARS", "set_vars", "SET_VARS", 260, 120,
           {"variables": {"LOAD_DT": f"{P_OUT('INIT_LOAD_DT')}.split('|')[0]",
                          "RUN_ID": f"{P_OUT('INIT_LOAD_DT')}.split('|')[1]"}},
           after=[("INIT_LOAD_DT", f"{P_STATUS('INIT_LOAD_DT')} == {OK}")])


PIPE_PARAMS = [{"name": "LOAD_DT_PARAM", "type": "string", "value": "",
                "description": "적재 기준일 YYYY-MM-DD. 비우면 오늘(KST). 재처리 시 지정"}]
USER_VARS = [{"name": "LOAD_DT", "type": "string", "value": ""}, {"name": "RUN_ID", "type": "string", "value": ""}]


def log_node(p, pid, x, y, after, ok_node, fail_msg_expr):
    """테이블 1건 결과 기록. 성공 판단은 마지막 실행 노드(ok_node)의 상태로."""
    p.node(pid, "WAIT_ANY", "wait_any", "WAIT_ANY", x, y, {}, after=after,
           desc="성공/실패 어느 경로로 와도 로그를 남기기 위해 '하나라도 도착하면 진행'")
    p.node(pid, "LOG_RESULT", "bash", "LOG_RESULT", x + 200, y,
           {"script": dsops_script('log --item "$ITEM" --run-id "$RUN_ID" --load-dt "$LOAD_DT" '
                                   '--status "$STATUS" --message "$MESSAGE"'),
            "env_variables": dict(PRESTO_ENV, ITEM=P_ITEM, RUN_ID=P_VAR("RUN_ID"), LOAD_DT=P_VAR("LOAD_DT"),
                                  STATUS=f"{P_STATUS(ok_node)} == {OK} ? 'SUCCESS' : 'FAIL'",
                                  MESSAGE=fail_msg_expr),
            "error_policy": "continue_on_error"},
           after=[("WAIT_ANY", None)], desc="meta.ctl_ingest_log 에 SUCCESS/FAIL 기록")


# =================================================================================
# Pipeline ① RAW - DBMS (제어 테이블 → 테이블 루프 → DDL 보장 → DataStage 적재)
# =================================================================================
def pl_raw_dbms():
    name, code, src_system = "PL_DAILY_RAW_ORA_SALES", "RAW_ORA_SALES", "ORA_SALES"
    p = Pipe(name, f"{src_system} 원천 테이블을 제어 테이블 기준으로 루프 돌며 Iceberg raw 적재")
    init_nodes(p, code)
    p.node("main", "LIST_TARGETS", "bash", "LIST_TARGETS", 460, 120,
           {"script": dsops_script(f'list-targets --src-system {src_system} --kind DBMS --fail-if-empty'),
            "env_variables": dict(PRESTO_ENV)},
           after=[("SET_VARS", None)], desc="meta.ctl_ingest_target 에서 use_yn='Y' 대상 → 'a|b|..;a|b|..'")
    p.loop("main", "LOOP_TABLES", "LOOP_TABLES", 660, 120, "body", P_OUT("LIST_TARGETS"), LOOP_PAR,
           after=[("LIST_TARGETS", f"{P_STATUS('LIST_TARGETS')} == {OK}")], parallelism=4,
           desc="테이블별 병렬 4개. 한 테이블 실패가 다른 테이블을 막지 않음")
    p.node("main", "CHECK_RUN", "bash", "CHECK_RUN", 900, 120,
           {"script": dsops_script('check-run --run-id "$RUN_ID"'),
            "env_variables": dict(PRESTO_ENV, RUN_ID=P_VAR("RUN_ID"))},
           after=[("LOOP_TABLES", None)], desc="이번 실행에 FAIL 이 1건이라도 있으면 파이프라인 실패 처리")

    # 루프 본문 -----------------------------------------------------------------------
    f = P_ITEM_FIELD
    p.node("body", "PREPARE_TARGET", "bash", "PREPARE_TARGET", 60, 120,
           {"script": dsops_script('prepare --item "$ITEM" --load-dt "$LOAD_DT"'),
            "env_variables": dict(PRESTO_ENV, ITEM=P_ITEM, LOAD_DT=P_VAR("LOAD_DT")),
            "error_policy": "continue_on_error"},
           desc="① CREATE TABLE IF NOT EXISTS(제어 테이블 DDL) ② 같은 적재일 파티션 삭제 ③ 증분 WHERE 출력")
    flow = "DS_RAW_ORA_GENERIC"
    p.node("body", "RUN_DS_RAW", "ds_job", "RUN_DS_RAW", 280, 120,
           {"job": DS_JOB_NAME.format(flow=flow),
            "job_parameters": {
                "SRC_SCHEMA": f(ITEM["src_schema"]),
                "SRC_TABLE": f(ITEM["src_object"]),
                "WHERE_COND": P_OUT("PREPARE_TARGET"),
                "TGT_SCHEMA": f(ITEM["tgt_schema"]),
                "TGT_TABLE": f(ITEM["tgt_table"]),
                "LOAD_DT": P_VAR("LOAD_DT"),
                "SRC_SYSTEM": f"'{src_system}'",
            },
            "error_policy": "continue_on_error"},
           after=[("PREPARE_TARGET", f"{P_STATUS('PREPARE_TARGET')} == {OK}")], desc=f"{flow} 실행 (테이블 파라미터 전달)")
    log_node(p, "body", 500, 120,
             after=[("PREPARE_TARGET", f"{P_STATUS('PREPARE_TARGET')} != {OK}"), ("RUN_DS_RAW", None)], ok_node="RUN_DS_RAW",
             fail_msg_expr=(f"{P_STATUS('PREPARE_TARGET')} != {OK} ? 'prepare failed' : "
                            f"'job ' + {P_STATUS('RUN_DS_RAW')}"))

    p.note("main", "n1", 40, 0, 900, 90,
           "**RAW 적재 (DBMS → Iceberg)**  대상 테이블은 JSON 이 아니라 `meta.ctl_ingest_target` 에서 관리.\n"
           "테이블 추가 = 제어 테이블 INSERT 1건 (DDL 은 type_converting 결과를 iceberg_ddl 컬럼에 저장)",
           ["LIST_TARGETS", "loop"])
    p.note("body", "n2", 40, 0, 700, 80,
           "**루프 1건 = 테이블 1개**  item = ctl_id|src_kind|src_dbms|src_schema|src_object|"
           "tgt_schema|tgt_table|load_type|incr_column", ["PREPARE_TARGET", "RUN_DS_RAW"])
    return name, "orchestration", p.doc(PIPE_PARAMS, USER_VARS, ["PS_ICEBERG", "PS_PRESTO"])


# =================================================================================
# Pipeline ② RAW - Veeva API (객체 루프 → 인증·페이지 반복 호출 → CSV → DataStage 적재)
# =================================================================================
def pl_raw_veeva():
    name, code, src_system = "PL_DAILY_RAW_VEEVA", "RAW_VEEVA", "VEEVA"
    p = Pipe(name, "Veeva Vault 객체를 VQL 로 여러 번(페이지) 호출해 CSV 로 저장 후 Iceberg raw 적재")
    init_nodes(p, code)
    p.node("main", "LIST_TARGETS", "bash", "LIST_TARGETS", 460, 120,
           {"script": dsops_script(f'list-targets --src-system {src_system} --kind API --fail-if-empty'),
            "env_variables": dict(PRESTO_ENV)},
           after=[("SET_VARS", None)], desc="Vault 객체 목록 (VQL 필드 목록은 제어 테이블 src_columns)")
    p.loop("main", "LOOP_OBJECTS", "LOOP_OBJECTS", 660, 120, "body", P_OUT("LIST_TARGETS"), LOOP_SEQ,
           after=[("LIST_TARGETS", f"{P_STATUS('LIST_TARGETS')} == {OK}")],
           desc="API 호출 한도(burst limit) 때문에 객체는 순차 처리")
    p.node("main", "CHECK_RUN", "bash", "CHECK_RUN", 900, 120,
           {"script": dsops_script('check-run --run-id "$RUN_ID"'),
            "env_variables": dict(PRESTO_ENV, RUN_ID=P_VAR("RUN_ID"))},
           after=[("LOOP_OBJECTS", None)], desc="FAIL 이 있으면 파이프라인 실패")

    f = P_ITEM_FIELD
    p.node("body", "PREPARE_TARGET", "bash", "PREPARE_TARGET", 60, 120,
           {"script": dsops_script('prepare --item "$ITEM" --load-dt "$LOAD_DT"'),
            "env_variables": dict(PRESTO_ENV, ITEM=P_ITEM, LOAD_DT=P_VAR("LOAD_DT")),
            "error_policy": "continue_on_error"},
           desc="테이블 보장 + 파티션 삭제 + 증분 기준 시각 출력 (비어 있으면 전체)")
    p.node("body", "EXTRACT_VAULT", "bash", "EXTRACT_VAULT", 280, 120,
           {"script": dsops_script('veeva-extract --item "$ITEM" --load-dt "$LOAD_DT" --watermark "$WATERMARK"'),
            "env_variables": dict(PRESTO_ENV, **COS_ENV, **VAULT_ENV, ITEM=P_ITEM, LOAD_DT=P_VAR("LOAD_DT"),
                                  WATERMARK=P_OUT("PREPARE_TARGET")),
            "error_policy": "continue_on_error"},
           after=[("PREPARE_TARGET", f"{P_STATUS('PREPARE_TARGET')} == {OK}")],
           desc="① /auth 세션 ② /query (VQL) ③ next_page 가 없을 때까지 반복 ④ CSV → Object Storage → 키 출력")
    flow = "DS_RAW_VEEVA_GENERIC"
    p.node("body", "RUN_DS_RAW", "ds_job", "RUN_DS_RAW", 500, 120,
           {"job": DS_JOB_NAME.format(flow=flow),
            "job_parameters": {
                "FILE_KEY": P_OUT("EXTRACT_VAULT"),
                "TGT_SCHEMA": f(ITEM["tgt_schema"]),
                "TGT_TABLE": f(ITEM["tgt_table"]),
                "LOAD_DT": P_VAR("LOAD_DT"),
                "SRC_SYSTEM": f"'{src_system}'",
            },
            "error_policy": "continue_on_error"},
           after=[("EXTRACT_VAULT", f"{P_STATUS('EXTRACT_VAULT')} == {OK}")], desc=f"{flow}: CSV → Iceberg")
    log_node(p, "body", 720, 120,
             after=[("PREPARE_TARGET", f"{P_STATUS('PREPARE_TARGET')} != {OK}"),
                    ("EXTRACT_VAULT", f"{P_STATUS('EXTRACT_VAULT')} != {OK}"), ("RUN_DS_RAW", None)], ok_node="RUN_DS_RAW",
             fail_msg_expr=(f"{P_STATUS('PREPARE_TARGET')} != {OK} ? 'prepare failed' : "
                            f"({P_STATUS('EXTRACT_VAULT')} != {OK} ? 'vault extract failed' : "
                            f"'job ' + {P_STATUS('RUN_DS_RAW')})"))
    p.note("main", "n1", 40, 0, 900, 90,
           "**RAW 적재 (Veeva Vault API)**  API 호출은 Bash 노드(dsops veeva-extract)가 담당: 인증 → VQL → "
           "next_page 반복 → 429/5xx 재시도 → burst 한도 잔여량 감시. 결과 CSV 는 Object Storage 에 남아 재적재 가능.",
           ["LIST_TARGETS", "loop"])
    p.note("body", "n2", 40, 0, 900, 80,
           "대량 전체 적재가 필요하면 VQL 대신 Vault **Direct Data API**(Full/Incremental 파일) 로 extract 노드만 교체",
           ["EXTRACT_VAULT"])
    return name, "orchestration", p.doc(PIPE_PARAMS, USER_VARS, ["PS_ICEBERG", "PS_PRESTO", "PS_COS", "PS_VEEVA"])


# =================================================================================
# Pipeline ③ 일 배치 마스터 (RAW 병렬 → BRONZE)
# =================================================================================
def pl_master():
    name, code = "PL_DAILY_MASTER", "MASTER"
    p = Pipe(name, "일 배치: RAW(ORA_SALES, VEEVA) 병렬 → bronze.sales_order")
    init_nodes(p, code)
    for nid, child, y in (("RUN_PL_RAW_ORA_SALES", "PL_DAILY_RAW_ORA_SALES", 40), ("RUN_PL_RAW_VEEVA", "PL_DAILY_RAW_VEEVA", 220)):
        p.node("main", nid, "pipeline_job", nid, 480, y,
               {"job": PIPE_JOB_NAME.format(pipeline=child),
                "job_parameters": {"LOAD_DT_PARAM": P_VAR("LOAD_DT")}},
               after=[("SET_VARS", None)], desc=f"{child} 를 같은 LOAD_DT 로 실행")
    p.node("main", "ENSURE_BRONZE_DDL", "bash", "ENSURE_BRONZE_DDL", 720, 40,
           {"script": sql_file_script("ddl/bronze/sales_order.sql"), "env_variables": dict(PRESTO_ENV)},
           after=[("RUN_PL_RAW_ORA_SALES", f"{P_STATUS('RUN_PL_RAW_ORA_SALES')} == {OK}")],
           desc="bronze 는 ORA_SALES 원천에만 의존 → VEEVA 실패와 무관하게 진행")
    flow = "DS_BRZ_SALES_ORDER"
    p.node("main", "RUN_DS_BRZ_SALES_ORDER", "ds_job", "RUN_DS_BRZ_SALES_ORDER", 960, 40,
           {"job": DS_JOB_NAME.format(flow=flow), "job_parameters": {"LOAD_DT": P_VAR("LOAD_DT")}},
           after=[("ENSURE_BRONZE_DDL", f"{P_STATUS('ENSURE_BRONZE_DDL')} == {OK}")])
    p.note("main", "n1", 40, 330, 900, 80,
           "**의존 관계는 마스터에서만 표현**  하위 파이프라인은 각자 단독 실행/재처리 가능 (LOAD_DT_PARAM 지정). "
           "bronze 가 늘어나면 brz 노드를 병렬로 추가", ["RUN_PL_RAW_ORA_SALES", "RUN_PL_RAW_VEEVA", "RUN_DS_BRZ_SALES_ORDER"])
    return name, "orchestration", p.doc(PIPE_PARAMS, USER_VARS, ["PS_ICEBERG", "PS_PRESTO"])


# =================================================================================
# 파라미터 셋 (값은 비밀 없이, 암호화 파라미터는 빈 값)
# =================================================================================
def paramsets():
    def ps(name, desc, params, value_sets=()):
        return name, "parameter_sets", {
            "parameter_set": {
                "name": name, "description": desc,
                "parameters": [{"name": n, "type": t, "value": v, "description": d} for n, t, v, d in params],
                "value_sets": [{"name": vs, "values": vals} for vs, vals in value_sets],
            }}
    return [
        ps("PS_ICEBERG", "Iceberg 카탈로그/스키마 이름", [
            ("CATALOG", "string", "iceberg_data", "watsonx.data Iceberg 카탈로그"),
            ("RAW_SCHEMA", "string", "raw", "raw 스키마"),
            ("BRZ_SCHEMA", "string", "bronze", "bronze 스키마"),
            ("SLV_SCHEMA", "string", "silver", "silver 스키마"),
            ("META_SCHEMA", "string", "meta", "제어/로그 테이블 스키마"),
        ], [("DEV", {"CATALOG": "iceberg_dev"}), ("PRD", {"CATALOG": "iceberg_data"})]),
        ps("PS_PRESTO", "Bash 노드에서 Presto REST 호출용 (DDL/제어 테이블)", [
            ("URL", "string", "https://<presto-host>:<port>", "watsonx.data Presto 엔드포인트"),
            ("USER", "string", "", "SaaS: ibmlhapikey_<사용자> / CPD: 사용자명"),
            ("PASSWORD", "encrypted", "", "API key 또는 비밀번호 (화면에서 입력)"),
        ]),
        ps("PS_COS", "Veeva 추출 CSV 를 둘 Object Storage (HMAC 키)", [
            ("ENDPOINT", "string", "https://s3.<region>.cloud-object-storage.appdomain.cloud", "S3 호환 엔드포인트"),
            ("REGION", "string", "<region>", "서명용 리전"),
            ("BUCKET", "string", "<landing-bucket>", "버킷"),
            ("LANDING_PREFIX", "string", "landing", "객체 키 접두어"),
            ("ACCESS_KEY_ID", "encrypted", "", "HMAC access key"),
            ("SECRET_ACCESS_KEY", "encrypted", "", "HMAC secret key"),
        ]),
        ps("PS_VEEVA", "Veeva Vault API 접속", [
            ("VAULT_DNS", "string", "<company>.veevavault.com", "Vault 도메인"),
            ("API_VERSION", "string", "v25.3", "Vault API 버전"),
            ("USER", "string", "", "통합 전용 계정"),
            ("PASSWORD", "encrypted", "", "화면에서 입력"),
            ("CLIENT_ID", "string", "datastage-raw-ingest", "X-VaultAPI-ClientID (호출 추적용)"),
        ]),
    ]


# =================================================================================
# =================================================================================
# import 용 뼈대 변환 / 접속 확인용 PROBE / ZIP / Bash 노드 스크립트 파일
# =================================================================================
def _fmt(v):
    return v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)


def skeleton(doc):
    """import 실패 위험이 있는 추측 속성(커넥션·노드 속성·파라미터 셋 참조)을 빼고
    노드·링크·배치·컬럼만 남긴다. 뺀 값은 노드 설명(description)에 '입력할 값'으로 옮긴다."""
    doc = json.loads(json.dumps(doc))
    schemas = {sc["id"]: sc for sc in doc.get("schemas", [])}
    for p in doc["pipelines"]:
        for n in p["nodes"]:
            ui_d = n["app_data"]["ui_data"]
            lines = [ui_d.get("description", "")] if ui_d.get("description") else []
            todo = []
            conn = n.pop("connection", None)
            if conn:
                todo.append(f"커넥션: {conn['ref']}")
                todo += [f"{k}: {_fmt(v)}" for k, v in conn.get("properties", {}).items()]
            for k, v in (n.pop("parameters", None) or {}).items():
                todo.append(f"{k}: {_fmt(v)}")
            for pt in n.get("inputs", []):
                for lk in pt.get("links", []):
                    for k, v in (lk.pop("parameters", None) or {}).items():
                        todo.append(f"[{lk.get('link_name')}] {k}: {_fmt(v)}")
            if n.get("op") == DS_OP["transformer"]:
                for pt in n.get("outputs", []):
                    sc = schemas.get(pt.get("schema_ref"), {})
                    for f in sc.get("fields", []):
                        if f.get("app_data", {}).get("derivation"):
                            todo.append(f"[{pt['app_data']['ui_data']['label']}] {f['name']} = "
                                        f"{f['app_data']['derivation']}")
            if todo:
                lines.append("■ 입력할 값\n" + "\n".join("- " + t for t in todo))
            if lines:
                ui_d["description"] = "\n".join(lines)
    ps = [x["name"] for x in doc.pop("external_paramsets", [])]
    if ps:
        doc["app_data"]["ui_data"]["description"] += " | 연결할 파라미터 셋: " + ", ".join(ps)
    return doc


def ds_probe():
    """import 형식 확인용 최소 플로우: Row Generator → Peek (커넥션 없음)."""
    n = "DS_PROBE_IMPORT"
    nodes = [
        {"id": uid(n, "gen"), "type": "execution_node", "op": DS_OP["row_generator"],
         "app_data": ui("Row_Generator_1", 80, 120, "import 확인용"),
         "outputs": [out_port(n, "gen", "Link_1", "s1")], "runtime_ref": DS_RUNTIME["id"]},
        {"id": uid(n, "peek"), "type": "execution_node", "op": DS_OP["peek"],
         "app_data": ui("Peek_1", 320, 120, "import 확인용"),
         "inputs": [in_port(n, "peek", "Link_1", "gen", "s1")], "runtime_ref": DS_RUNTIME["id"]},
    ]
    schemas = [record(n, "s1", [fld("COLUMN_1", "VARCHAR", 100)])]
    return n, flow_doc(n, "import 형식 확인용 (노드 2개, 링크 1개)", nodes, schemas, [], [], [], DS_RUNTIME)


ZIP_FORMATS = {
    # A: export 파일처럼 data_intg_flow/<이름>.json 에 플로우 문서를 그대로
    "A": lambda doc: doc,
    # B: REST API(플로우 생성) 요청 본문 형태로 감싼 것
    "B": lambda doc: {"pipeline_flows": doc},
}


def zip_bytes(entries):
    """항상 같은 결과가 나오도록 파일 시각을 고정한 ZIP."""
    import io
    import zipfile
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for name, data in sorted(entries.items()):
            info = zipfile.ZipInfo(name, date_time=(2026, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(info, data)
    return buf.getvalue()


def bash_node_files(name, doc):
    """파이프라인 Bash 노드 스크립트를 화면에 붙여 넣기 쉽게 파일로 뽑는다."""
    out = {}
    for p in doc["pipelines"]:
        for n in p["nodes"]:
            prm = n.get("parameters") or {}
            if n.get("op") != PIPE_OP["bash"] or "script" not in prm:
                continue
            label = n["app_data"]["ui_data"]["label"]
            env_lines = "\n".join(f"#   {k} = {v}" for k, v in (prm.get("env_variables") or {}).items())
            head = (f"# 파이프라인: {name}  /  노드: {label}  (Run Bash script)\n"
                    f"# 설명: {n['app_data']['ui_data'].get('description', '')}\n"
                    f"# 오류 처리: {prm.get('error_policy', 'fail_on_error')}\n"
                    "# 노드의 환경 변수에 아래를 설정 (오른쪽은 파이프라인 식):\n" + env_lines + "\n\n")
            out[os.path.join("scripts", "bash_nodes", f"{name}__{label}.sh")] = head + prm["script"]
    return out


def build_all():
    out, binaries = {}, {}
    flows = {}
    for fn in (ds_raw_dbms, ds_raw_veeva, ds_brz_sales_order):
        name, folder, doc = fn()
        flows[name] = skeleton(doc)
        out[os.path.join(folder, name + ".json")] = flows[name]
    for fn in (pl_raw_dbms, pl_raw_veeva, pl_master):
        name, folder, doc = fn()
        out[os.path.join(folder, name + ".json")] = doc
        for rel, text in bash_node_files(name, doc).items():
            binaries[rel] = text.encode("utf-8")
    for name, folder, doc in paramsets():
        out[os.path.join(folder, name + ".json")] = doc

    probe_name, probe = ds_probe()
    dump = lambda d: (json.dumps(d, ensure_ascii=False, indent=2) + "\n").encode("utf-8")  # noqa: E731
    for fmt, wrap in ZIP_FORMATS.items():
        binaries[f"dist/PROBE_{fmt}.zip"] = zip_bytes({f"data_intg_flow/{probe_name}.json": dump(wrap(probe))})
        binaries[f"dist/DATASTAGE_FLOWS_{fmt}.zip"] = zip_bytes(
            {f"data_intg_flow/{n}.json": dump(wrap(d)) for n, d in flows.items()})
    texts = {k: (json.dumps(v, ensure_ascii=False, indent=2) + "\n").encode("utf-8") for k, v in out.items()}
    texts.update(binaries)
    return texts


def main(argv):
    files = build_all()
    stale = []
    for rel, data in files.items():
        path = os.path.join(ROOT, rel)
        if "--check" in argv:
            cur = open(path, "rb").read() if os.path.exists(path) else None
            if cur != data:
                stale.append(rel)
            continue
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
        print(rel)
    if stale:
        print("최신이 아닌 파일:", *stale, sep="\n  ")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
