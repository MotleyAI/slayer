"""Publish a live .tds, then try connection update + refresh on it and on a workbook.

usage: drive_extra.py <server_url> <admin_user> <admin_password> <pg_port> <tds> <workbook_name>
"""

import json
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from urllib.parse import quote
from xml.sax.saxutils import quoteattr

SERVER, USER, PW, PG_PORT, TDS, WB_NAME = sys.argv[1:7]
API = "3.19"
BASE = f"{SERVER}/api/{API}"


def req(method, url, body=None, headers=None):
    r = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(r, timeout=600) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


st, body = req("POST", f"{BASE}/auth/signin", json.dumps(
    {"credentials": {"name": USER, "password": PW, "site": {"contentUrl": ""}}}).encode(),
    {"Content-Type": "application/json", "Accept": "application/json"})
cred = json.loads(body)["credentials"]
TOKEN, SITE = cred["token"], cred["site"]["id"]
H = {"X-Tableau-Auth": TOKEN, "Accept": "application/json"}
st, body = req("GET", f"{BASE}/sites/{SITE}/projects?filter=name:eq:default", headers=H)
PROJECT = json.loads(body)["projects"]["project"][0]["id"]


def show(label, st, body):
    print(label, st, body[:700].decode(errors="replace"), flush=True)


# 1. publish live data source
tds = Path(TDS)
payload = (f'<tsRequest><datasource name={quoteattr(tds.stem)}><connectionCredentials name="probe" password="capture-token" '
           f'embed="true" /><project id="{PROJECT}" /></datasource></tsRequest>')
b = uuid.uuid4().hex
parts = (f"--{b}\r\nContent-Disposition: name=\"request_payload\"\r\nContent-Type: text/xml\r\n\r\n{payload}\r\n"
         f"--{b}\r\nContent-Disposition: name=\"tableau_datasource\"; filename=\"{tds.name}\"\r\n"
         f"Content-Type: application/octet-stream\r\n\r\n").encode() + tds.read_bytes() + f"\r\n--{b}--\r\n".encode()
st, body = req("POST", f"{BASE}/sites/{SITE}/datasources?overwrite=true", parts,
               {**H, "Content-Type": f"multipart/mixed; boundary={b}"})
show("publish-datasource", st, body)
ds_id = json.loads(body)["datasource"]["id"] if st in (200, 201) else None

if ds_id:
    st, body = req("POST", f"{BASE}/sites/{SITE}/datasources/{ds_id}/refresh", b"<tsRequest />",
                   {**H, "Content-Type": "application/xml"})
    show("refresh-datasource", st, body)
    st, body = req("GET", f"{BASE}/sites/{SITE}/datasources/{ds_id}/connections", headers=H)
    show("datasource-connections", st, body)
    for c in json.loads(body).get("connections", {}).get("connection", []):
        upd = (f'<tsRequest><connection serverAddress="127.0.0.1" serverPort="{PG_PORT}" userName="probe" '
               f'password="capture-token" embedPassword="true" /></tsRequest>')
        st, body = req("PUT", f"{BASE}/sites/{SITE}/datasources/{ds_id}/connections/{c['id']}", upd.encode(),
                       {**H, "Content-Type": "application/xml"})
        show("update-datasource-connection", st, body)

# 2. workbook: connection update + refresh
st, body = req("GET", f"{BASE}/sites/{SITE}/workbooks?filter=name:eq:{quote(WB_NAME, safe='')}", headers=H)
wb = json.loads(body)["workbooks"]["workbook"][0]["id"]
st, body = req("GET", f"{BASE}/sites/{SITE}/workbooks/{wb}/connections", headers=H)
show("workbook-connections", st, body)
for c in json.loads(body).get("connections", {}).get("connection", []):
    upd = (f'<tsRequest><connection serverAddress="127.0.0.1" serverPort="{PG_PORT}" userName="probe" '
           f'password="capture-token" embedPassword="true" /></tsRequest>')
    st, body = req("PUT", f"{BASE}/sites/{SITE}/workbooks/{wb}/connections/{c['id']}", upd.encode(),
                   {**H, "Content-Type": "application/xml"})
    show("update-workbook-connection", st, body)
st, body = req("POST", f"{BASE}/sites/{SITE}/workbooks/{wb}/refresh", b"<tsRequest />",
               {**H, "Content-Type": "application/xml"})
show("refresh-workbook", st, body)
