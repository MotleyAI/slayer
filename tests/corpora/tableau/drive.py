"""Publish .twb workbooks to Tableau Server via REST and fetch view data/images to trigger live queries.

usage: drive.py <server_url> <admin_user> <admin_password> <pg_port> <out_dir> <twb>...
"""

import json
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from xml.sax.saxutils import quoteattr

SERVER, USER, PW, PG_PORT, OUT = sys.argv[1:6]
TWBS = [Path(p) for p in sys.argv[6:]]
OUT_DIR = Path(OUT)
OUT_DIR.mkdir(parents=True, exist_ok=True)


def req(method: str, url: str, body: bytes | None = None, headers: dict | None = None, timeout: int = 600):
    r = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


st, body = req("GET", f"{SERVER}/api/2.4/serverinfo", headers={"Accept": "application/json"})
info = json.loads(body)["serverInfo"]
API = info["restApiVersion"]
print("serverinfo", info, flush=True)
BASE = f"{SERVER}/api/{API}"

st, body = req("POST", f"{BASE}/auth/signin", json.dumps(
    {"credentials": {"name": USER, "password": PW, "site": {"contentUrl": ""}}}).encode(),
    {"Content-Type": "application/json", "Accept": "application/json"})
assert st == 200, (st, body)
cred = json.loads(body)["credentials"]
TOKEN, SITE = cred["token"], cred["site"]["id"]
H = {"X-Tableau-Auth": TOKEN, "Accept": "application/json"}

st, body = req("GET", f"{BASE}/sites/{SITE}/projects?filter=name:eq:default", headers=H)
PROJECT = json.loads(body)["projects"]["project"][0]["id"]


def publish(twb: Path) -> str | None:
    payload = f"""<tsRequest><workbook name={quoteattr(twb.stem)} showTabs="true"><connections>
<connection serverAddress="127.0.0.1" serverPort="{PG_PORT}"><connectionCredentials name="probe" password="capture-token" embed="true" /></connection>
</connections><project id="{PROJECT}" /></workbook></tsRequest>"""
    boundary = uuid.uuid4().hex
    parts = (
        f"--{boundary}\r\nContent-Disposition: name=\"request_payload\"\r\nContent-Type: text/xml\r\n\r\n{payload}\r\n"
        f"--{boundary}\r\nContent-Disposition: name=\"tableau_workbook\"; filename=\"{twb.name}\"\r\n"
        f"Content-Type: application/octet-stream\r\n\r\n"
    ).encode() + twb.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
    st, body = req("POST", f"{BASE}/sites/{SITE}/workbooks?overwrite=true&workbookType={twb.suffix[1:]}", parts,
                   {**H, "Content-Type": f"multipart/mixed; boundary={boundary}"})
    print("publish", twb.name, st, body[:600].decode(errors="replace"), flush=True)
    if st not in (200, 201):
        return None
    return json.loads(body)["workbook"]["id"]


summary = []
for twb in TWBS:
    wb = publish(twb)
    if not wb:
        summary.append({"workbook": twb.name, "publish": "failed"})
        continue
    st, body = req("GET", f"{BASE}/sites/{SITE}/workbooks/{wb}/views", headers=H)
    views = json.loads(body)["views"]["view"]
    for v in views:
        rec = {"workbook": twb.name, "view": v["name"]}
        for kind, q in [("data", "maxAge=1"), ("image", "maxAge=1&resolution=high")]:
            t0 = time.time()
            st, body = req("GET", f"{BASE}/sites/{SITE}/views/{v['id']}/{kind}?{q}", headers={"X-Tableau-Auth": TOKEN})
            ext = "csv" if kind == "data" else "png"
            if st == 200:
                (OUT_DIR / f"{twb.stem}__{v['name']}.{ext}").write_bytes(body)
                rec[kind] = f"200 ({len(body)} bytes, {time.time() - t0:.1f}s)"
            else:
                rec[kind] = f"{st}: {body[:400].decode(errors='replace')}"
        print(json.dumps(rec), flush=True)
        summary.append(rec)

(OUT_DIR / "summary.json").write_text(json.dumps(summary, indent=1))
