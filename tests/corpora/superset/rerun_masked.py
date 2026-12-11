"""Probe: re-run captured failing data statements with quoted non-identifier aliases and TO_DATE masked."""
import json, re, sys
import psycopg2
port = int(open(sys.argv[2]).read())
rows = [json.loads(l) for l in open(sys.argv[1])]
seen = set()
conn = psycopg2.connect(host="127.0.0.1", port=port, user="t", password="capture-token", dbname="jaffle_shop")
conn.autocommit = True
for i, r in enumerate(rows):
    if r["kind"] == "error" or i + 1 >= len(rows) or rows[i + 1]["kind"] != "error":
        continue
    sql = r["sql"]
    if re.search(r"pg_catalog|pg_index|pg_backend_pid|TO_CHAR|TEMPORARY|DROP TABLE|^\s*$|pg_constraint|_pg_expandarray", sql, re.I):
        continue
    masked = sql
    for n, name in enumerate(dict.fromkeys(re.findall(r'AS "([^"]+)"', sql))):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            masked = masked.replace('"' + name + '"', f'"m{n}"')
    masked = re.sub(r"TO_DATE\('([^']*)', 'YYYY-MM-DD'\)", r"DATE '\1'", masked)
    key = re.sub(r"\s+", " ", masked)
    if key in seen:
        continue
    seen.add(key)
    try:
        with conn.cursor() as cur:
            cur.execute(masked)
            print("OK ", len(cur.fetchall()), key[:160])
    except Exception as e:
        print("ERR", getattr(e, "pgcode", None), str(e).splitlines()[0][:200], "|", key[:400])
