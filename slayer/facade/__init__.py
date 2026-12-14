"""What the two wire protocols share: statement routing, the wire catalog and its metadata tables.

Arrow Flight SQL (``slayer/flight/``) and the Postgres wire protocol (``slayer/pg_facade/``) answer probes and catalog
queries themselves and hand every other statement to SLayer SQL as the text the client sent. That routing, the catalog
both render from the relation catalog of ``slayer.lang``, and the ``RowBatch`` their own answers travel in live here,
pyarrow-free.
"""
