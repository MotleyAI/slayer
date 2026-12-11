"""Probe (runs inside the Superset container): every SQLAlchemy inspector call Superset makes, per table."""

import sys
import traceback

import sqlalchemy as sa

port = sys.argv[1]
engine = sa.create_engine(f"postgresql+psycopg2://t:capture-token@127.0.0.1:{port}/jaffle_shop")
print("sqlalchemy", sa.__version__)
insp = sa.inspect(engine)
schema = "jaffle_shop"
for name in insp.get_table_names(schema=schema):
    for call in ("get_columns", "get_pk_constraint", "get_foreign_keys", "get_indexes", "get_unique_constraints",
                 "get_check_constraints", "get_table_comment"):
        try:
            out = getattr(insp, call)(name, schema=schema)
            print("OK ", name, call, str(out)[:300])
        except Exception as e:
            print("ERR", name, call, type(e).__name__, str(e).splitlines()[0][:300])
    break
print("views", insp.get_view_names(schema=schema))
