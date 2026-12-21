# Redshift example

Redshift is a Tier 1 database: full integration test coverage plus this verify script. Like Snowflake it has no
`docker-compose.yml`: Redshift has no local image, so you need a Redshift Serverless workgroup or a provisioned
cluster.

## 1. Install the extra

```bash
pip install 'motley-slayer[redshift]'
```

The extra pulls in `sqlalchemy-redshift` and `redshift-connector`.

## 2. Seed the demo tables

```bash
export RS_HOST=<workgroup>.<account>.<region>.redshift-serverless.amazonaws.com
export RS_USER=<user> RS_PASSWORD=<password> RS_DATABASE=<database>
export RS_SCHEMA=public  # or <user>, if a schema named after the user exists
python ../seed.py "redshift+redshift_connector://$RS_USER:$RS_PASSWORD@$RS_HOST:5439/$RS_DATABASE"
```

This drops and recreates the four canonical tables (`regions`, `customers`, `products`, `orders`) in the first schema
of the user's `search_path` (`public`, unless a schema named after the user exists; `RS_SCHEMA` names it) and
inserts the standard fixture dataset. URL-encode a password holding `@`, `:` or `/`.

## 3. Register the datasource and ingest

```bash
slayer datasources create 'redshift://${RS_USER}:${RS_PASSWORD}@${RS_HOST}:5439/${RS_DATABASE}' \
  --name demo --schema "$RS_SCHEMA" --ingest
```

`${…}` references are resolved when the datasource connects, so the password is not stored. Redshift reports its
declared (unenforced) `PRIMARY KEY` and `FOREIGN KEY` constraints, so ingestion discovers the relationships.

The same datasource as typed fields:

```yaml
# datasources/demo.yaml
name: demo
type: redshift
host: ${RS_HOST}
database: ${RS_DATABASE}
username: ${RS_USER}
password: ${RS_PASSWORD}
schema_name: ${RS_SCHEMA}
```

SLayer connects with TLS `verify-full`, read-only, through `redshift_connector` (`redshift+psycopg2://` URLs also
work).

## 4. Verify

```bash
slayer serve &
python verify.py
```

`verify.py` runs the battery the other Tier 1 examples run: ingestion, rollup relationships, field types and the
aggregation matrix (`median`, `percentile`, `stddev_samp/pop`, `var_samp/pop`, `corr`, `covar_samp/pop`).
