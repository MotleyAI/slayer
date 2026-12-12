"""Register the capturing server in Superset, reflect its schemas and tables, create and refresh a dataset per table.

usage: drive_superset.py <port_file> <datasets_out.json>
"""

import json
import sys
from typing import Any

import requests

BASE = "http://127.0.0.1:18088"
PORT = int(open(sys.argv[1]).read().strip())
s = requests.Session()


def call(method: str, path: str, **kw: Any) -> tuple[int, Any]:
    r = s.request(method, BASE + path, timeout=120, **kw)
    try:
        body = r.json()
    except ValueError:
        body = r.text[:300]
    return r.status_code, body


tok = call("POST", "/api/v1/security/login",
           json={"username": "admin", "password": "admin", "provider": "db", "refresh": True})[1]["access_token"]
s.headers["Authorization"] = f"Bearer {tok}"
s.headers["X-CSRFToken"] = call("GET", "/api/v1/security/csrf_token/")[1]["result"]
s.headers["Referer"] = BASE

uri = f"postgresql+psycopg2://tester:capture-token@127.0.0.1:{PORT}/jaffle_shop"
code, body = call("POST", "/api/v1/database/test_connection/", json={"sqlalchemy_uri": uri, "database_name": "slayer"})
print("test_connection", code, str(body)[:300])
code, body = call("GET", "/api/v1/database/?q=(filters:!((col:database_name,opr:eq,value:slayer)))")
if body.get("count"):
    db_id = body["result"][0]["id"]
    print("update db", call("PUT", f"/api/v1/database/{db_id}", json={"sqlalchemy_uri": uri})[0])
else:
    code, body = call("POST", "/api/v1/database/", json={
        "database_name": "slayer", "sqlalchemy_uri": uri, "expose_in_sqllab": True, "allow_run_async": False})
    print("create db", code, str(body)[:300])
    db_id = body["id"]
print("db", db_id)

code, body = call("GET", f"/api/v1/database/{db_id}/schemas/")
print("schemas", code, body)
schemas = [x for x in body.get("result", []) if x not in ("pg_catalog", "information_schema")]
tables = {}
for sch in schemas:
    code, body = call("GET", f"/api/v1/database/{db_id}/tables/?q=(schema_name:{sch})")
    print("tables", sch, code, [t["value"] for t in body.get("result", [])] if code == 200 else body)
    for t in body.get("result", []) if code == 200 else []:
        code2, meta = call("GET", f"/api/v1/database/{db_id}/table_metadata/?name={t['value']}&schema={sch}")
        print("  table_metadata", t["value"], code2, json.dumps(meta)[:600])
        tables[(sch, t["value"])] = meta

ds_ids = {}
for (sch, name) in tables:
    code, body = call("GET", f"/api/v1/dataset/?q=(filters:!((col:table_name,opr:eq,value:{name})))")
    if body.get("count"):
        ds_ids[name] = body["result"][0]["id"]
        continue
    code, body = call("POST", "/api/v1/dataset/", json={"database": db_id, "schema": sch, "table_name": name})
    print("create dataset", name, code, str(body)[:200])
    if code in (200, 201):
        ds_ids[name] = body["id"]
for name, i in ds_ids.items():
    code, body = call("PUT", f"/api/v1/dataset/{i}/refresh")
    print("refresh", name, code, str(body)[:200])
    code, body = call("GET", f"/api/v1/dataset/{i}")
    cols = [(c["column_name"], c.get("type"), c.get("is_dttm")) for c in body["result"]["columns"]]
    print("  columns", name, cols)
json.dump(ds_ids, open(sys.argv[2], "w"))
print("datasets", ds_ids)
