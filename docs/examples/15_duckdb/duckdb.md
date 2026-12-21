# Query a CSV file with DuckDB

In this tutorial, you put a semantic layer over a CSV file on the web, from the terminal. At the end,
one short query groups months by their weather and ranks them by rainfall.

DuckDB reads the file straight from its URL, and SLayer reads DuckDB. Nothing is copied to your disk. Two notebooks run
the same steps: [from the command line](https://github.com/MotleyAI/slayer/blob/main/docs/examples/15_duckdb/duckdb_cli_nb.ipynb) and
[in Python](https://github.com/MotleyAI/slayer/blob/main/docs/examples/15_duckdb/duckdb_python_nb.ipynb).

## 1. Install the DuckDB command line

Install SLayer as in the [Quickstart](../../getting-started/index.md). Then:

```bash
curl -fsSL https://install.duckdb.org | bash
```

## 2. Make a view over the file

```bash
duckdb weather.duckdb -c \
  "CREATE VIEW weather AS SELECT * FROM read_csv_auto('https://cdn.jsdelivr.net/npm/vega-datasets@2/data/seattle-weather.csv')"
```

The view holds four years of Seattle weather, one row per day. DuckDB fetches the file each time you query the view.

## 3. Connect SLayer

```bash
slayer datasources create "duckdb:///$PWD/weather.duckdb" --name weather_db --ingest
```

```text
Created datasource 'weather_db' (duckdb).
Created: weather (6 fields) [view]
```

SLayer reads the view's columns and makes a `weather` dataset from them. You write no dataset by hand.

## 4. Run a first query

!!! note "Illustrative schema"
    The `weather` dataset comes from step 3, not from the demo.

```bash
slayer query '{"population": "weather", "dimensions": ["weather.weather"], "metrics": [{"metric": "count(weather.*)", "alias": "days"}]}'
```

```text
weather.weather | days
--------------- | ----
drizzle | 53
fog | 101
rain | 641
snow | 26
sun | 640
```

## 5. Group by an aggregate, and rank

This query groups each month as `warm` or `cool` by its average high temperature. It also ranks the months by
rainfall. Save it as `hero.json`:

!!! note "Illustrative schema"
    The `weather` dataset comes from step 3, not from the demo.

```json
{
  "population": "weather",
  "time_dimensions": [{"field": "weather.date", "granularity": "month"}],
  "dimensions": [
    {"field": "CASE WHEN avg(weather.temp_max, partition_by=weather.date) >= 18 THEN 'warm' ELSE 'cool' END", "alias": "season"}
  ],
  "metrics": [
    {"metric": "sum(weather.precipitation)", "alias": "total_rain"},
    {"metric": "rank(sum(weather.precipitation), direction='desc')", "alias": "rain_rank"}
  ],
  "order": [{"field": "rain_rank", "direction": "asc"}]
}
```

```bash
slayer query @hero.json
```

You get all 48 months, the wettest first. Nine of the ten wettest are cool months:

```text
season | weather.date | total_rain | rain_rank
------ | ------------ | ---------- | ---------
cool | 2015-12-01 | 285 | 1.00
cool | 2014-03-01 | 240 | 2.00
cool | 2015-11-01 | 213 | 3.00
...
```

## 6. Compare with the SQL

```bash
slayer query @hero.json --dry-run
```

This prints the SQL SLayer writes for the query: about 60 lines. Which of the two is your agent more likely to get
right, every time?

## Next

- [Expressions](../../concepts/expressions.md): aggregations, `partition_by` and the transforms such as `rank`.
- [Ingestion](../../concepts/ingestion.md): how SLayer makes datasets from your tables.
- [Datasources](../../configuration/datasources.md): connect DuckDB files and other databases.
