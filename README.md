# Sales Data Lake

Postgres → MinIO → ClickHouse, orchestrated by Airflow, modelled with dbt.

[**Case study with screenshots →**](https://kariandrrr.github.io/de_portfolio/projects/project-1/)

[![ci](https://github.com/Kariandrrr/sales_data_lake/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/Kariandrrr/sales_data_lake/actions/workflows/ci.yml)

---

A data pipeline for the Olist e-commerce dataset: **Python for EL, dbt for transformations, ClickHouse as the
analytical store, Airflow for orchestration, Metabase for BI.**

The project started as a pure-pandas pipeline where ClickHouse was only used as a file viewer over Parquet in MinIO. It
has been rebuilt so that the columnar database actually does its job — storing and serving analytical tables — while dbt
owns the transformation layer.

---

## Why this exists

The original pipeline did everything in pandas:

```
CSV → Postgres → Parquet in MinIO → pandas transforms → Parquet → ClickHouse VIEW over s3() → Metabase
```

Three problems with that:

| Problem | Consequence |
| --- | --- |
| ClickHouse was a `SELECT * FROM s3(...)` wrapper | every Metabase query re-read the Parquet file; the columnar engine did no work |
| All transformations ran in pandas memory | does not scale past a single machine |
| Validation was a standalone script | easy to forget, no schema contract, no history |

The rebuild splits **EL from T**:

- **EL stays in Python** — it is good at talking to Postgres and S3.
- **T moves to dbt** — declarative SQL, dependency graph inferred from `ref()`, tests living next to models, generated
  lineage.
- **ClickHouse stores `gold` as `MergeTree` tables** — Metabase reads from disk, not from object storage. `silver` is a
  set of views over `raw`; see [Why gold is a table and silver is not](#why-gold-is-a-table-and-silver-is-not).

---

## Architecture

```
┌──────────────┐
│  data_csv/   │   9 Olist CSV files (not in git, see Quickstart)
└──────┬───────┘
       │  python: scripts/load_data.py
       ▼
┌──────────────────────────────┐
│  Postgres  sales_db.public   │   9 tables; 4 facts carry _ingested_at
└──────┬───────────────────────┘
       │  python: pipelines/bronze/extract_to_bronze.py
       │  (read_sql → to_parquet → upload)
       ▼
┌──────────────────────────────────────────────┐
│  MinIO  bronze/                              │
│    facts:  bronze/dt=<ds>/<table>/<table>.parquet   ← daily delta
│    dims:   bronze/<table>/<table>.parquet           ← full snapshot
└──────┬───────────────────────────────────────┘
       │
       │  ClickHouse  ENGINE = S3(url, key, secret, 'Parquet')
       │  raw.* holds no data — it is a window into bronze
       ▼
┌──────────────────────────────┐
│  ClickHouse  raw             │   8 S3-engine tables
│                              │   facts read dt=*/<table>/<table>.parquet
└──────┬───────────────────────┘
       │  dbt: source('ch_raw', ...)
       ▼
┌──────────────────────────────┐
│  ClickHouse  silver  (VIEW)  │   stg_ch__* ×8  (staging)
│                              │   int_* ×3      (intermediate)
└──────┬───────────────────────┘
       │  dbt: ref()
       ▼
┌──────────────────────────────┐
│  ClickHouse  gold  (TABLE)   │   mart_sales_by_category
│  MergeTree                   │   mart_geo_analytics
│                              │   mart_seller_performance
│                              │   mart_delivery_performance
│                              │   mart_review_scores
└──────┬───────────────────────┘
       │
       ▼
┌──────────────────────────────┐
│  Metabase  "Olist analytics" │
└──────────────────────────────┘

Orchestration: Airflow 3 (Celery)
  bronze ×8 (parallel, pool bronze_extract)
    → check_data (branch on parquet hashes)
        ├─ any table changed → dbt build tag:silver → tag:gold → dbt docs
        └─ nothing changed   → notify_unchanged
    → finish (writes the hash snapshot)
```

Each layer reads only from the layer above it. Any layer can be rebuilt without touching the others.

---

## Stack

| Layer | Technology | Role |
| --- | --- | --- |
| Extraction | Python 3.12, pandas, SQLAlchemy | CSV → Postgres, Postgres → Parquet |
| Object storage | MinIO (S3-compatible) | bronze archive |
| File format | Parquet | columnar, schema-carrying, compressible |
| Warehouse | ClickHouse 26.9 | silver (views) + gold (`MergeTree`), S3 engine |
| Transformation | dbt-core 1.12 + dbt-clickhouse 1.10 | models, tests, seeds, macros |
| Orchestration | Apache Airflow 3.3 (Celery) | scheduling, retries, history |
| BI | Metabase | dashboards |
| Infra | Docker Compose, uv | local environment, CI |

---

## Repository layout

```
sales_data_lake/
├── docker-compose.yml              root stack: postgres_source, minio, clickhouse, metabase
├── clickhouse-low-mem.xml          server memory limits for the 2 GB container
├── .env.example                    variables read by the root stack and by src/config.py
├── src/                            EL layer (Python)
│   ├── config.py                   pydantic-settings, fails fast on missing env vars
│   ├── clients/                    boto3 client + bucket helper
│   ├── generator/                  synthetic data for a given day (demos incremental runs)
│   ├── pipelines/bronze/
│   │   ├── extract_to_bronze.py    Postgres → Parquet in MinIO
│   │   └── cleanup_bronze.py       drop old dt= partitions
│   └── scripts/
│       ├── load_data.py            CSV → Postgres
│       ├── dump-raw-ddl.sh         dump live raw.* DDL into dbt_lake/sql/
│       ├── apply-raw-ddl.sh        apply dbt_lake/sql/ to ClickHouse
│       ├── reconcile.sh            compare a mart before and after a refactor
│       └── verify-dbt.sh           post-build checks (counts, stale columns, idempotency)
│
├── dbt_lake/                       transformation layer
│   ├── dbt_project.yml
│   ├── profiles.example.yml        copy to profiles.yml (git-ignored) before running dbt
│   ├── .ci/profiles.yml            dummy profile used by CI (dbt parse, no connection)
│   ├── packages.yml                dbt_utils, dbt_expectations, codegen, audit_helper
│   ├── Makefile                    deps / build / test / docs
│   ├── macros/                     hash_pii.sql, generate_schema_name.sql
│   ├── seeds/                      category_translations_extra.csv
│   ├── sql/clickhouse_raw_s3_tables.sql    DDL for the 8 S3-engine tables (generated)
│   └── models/
│       ├── staging/clickhouse/     8 stg_ch__* + sources + tests
│       ├── intermediate/clickhouse/  int_sales_base, int_orders_delivery, int_orders_delivery_per_order
│       └── marts/clickhouse/        5 mart_* + tests
│
└── airflow-docker/                 orchestrator
    ├── docker-compose.yaml         Airflow 3 with Celery and Redis
    ├── Dockerfile                  Airflow + dbt + uv
    ├── .env.example                variables this compose project needs
    ├── dags/medallion_pipeline.py  the DAG
    └── requirements*.txt           pinned requirements for the image
```

---

## Data model

### Sources (`raw`, ClickHouse, S3 engine)

`orders`, `order_items`, `customers`, `products`, `sellers`, `order_payments`, `order_reviews`,
`product_category_name_translation`. Each is declared once in `models/staging/clickhouse/_raw_sources.yml`.

Four of them — `orders`, `order_items`, `order_payments`, `order_reviews` — carry `_ingested_at` in Postgres and are
extracted as daily deltas; the rest are full snapshots. The extract detects this from
`information_schema.columns`, so adding the column to another table is enough to make it incremental.

### Staging (`silver`)

One view per source table, prefixed with the source: `stg_ch__orders`, `stg_ch__order_items`, and so on. These models:

- rename columns to consistent snake_case
- cast types (`String` dates → `DateTime`, `Float64` money → `Decimal(18,2)`)
- trim and normalise text (`initcapUTF8`, `lower`, `trimBoth`)
- hash the zip code (`zip_code_hash`) — masking, not anonymisation: a five-digit prefix is trivially brute-forced
- deduplicate facts by `_ingested_at`, keeping the most recently ingested row

No joins, no aggregation — staging only makes sources usable.

### Intermediate (`silver`)

| Model | Grain |
| --- | --- |
| `int_sales_base` | one order item, joined with customer, product, seller and category translation |
| `int_orders_delivery` | delivered order items only, with actual and estimated delivery dates |
| `int_orders_delivery_per_order` | one delivered order, collapsed from its items |

`int_sales_base` holds the six-table join; the delivery chain starts from it through `ref()` instead of repeating the
join.

### Marts (`gold`)

| Mart | Grain | Columns |
| --- | --- | --- |
| `mart_sales_by_category` | category | `product_category_name_english`, `total_orders`, `total_items_sold`, `total_revenue`, `total_freight`, `avg_item_price` |
| `mart_geo_analytics` | state + city | `customer_state`, `customer_city`, `total_orders`, `unique_customers`, `total_spent`, `avg_freight_cost` |
| `mart_seller_performance` | seller | `seller_id`, `total_orders_fulfilled`, `total_items_sold`, `total_gross_revenue`, `first_order_at`, `last_order_at` |
| `mart_delivery_performance` | delivered order item | `order_id`, `order_item_id`, `customer_state`, `seller_id`, `purchase_days`, `estimated_days`, `late_days`, `is_late` |
| `mart_review_scores` | delay bucket | `delay_bucket` (`0`, `1-3`, `4-7`, `8+`, `unknown`), `avg_review_score`, `share_low_scores`, `review_count`, `bucket_share`, `score_rank` |

`late_days` is floored at 0, so an early delivery is 0, not a negative number. `unknown` collects orders that have no
estimated delivery date: that is a gap in the data, not a delay.

---

## Quickstart

### Prerequisites

- Docker + Docker Compose
- `uv`
- the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) — 9 CSV files, ~120 MB

### 1. Network, environment and data

Both compose projects join an existing network, and none of the secrets are in git:

```bash
docker network create de-network

cp .env.example .env
cp airflow-docker/.env.example airflow-docker/.env
cp dbt_lake/profiles.example.yml dbt_lake/profiles.yml

# open both .env files and replace every change-me
```

Put the 9 CSVs (their original `olist_*.csv` names) into `data_csv/`:

```bash
mkdir -p data_csv && mv ~/Downloads/olist_*.csv data_csv/
```

### 2. Start the infrastructure

```bash
docker compose up -d
docker compose -f airflow-docker/docker-compose.yaml up -d
```

| Service | URL | Credentials |
| --- | --- | --- |
| MinIO console | http://localhost:9001 | the `MINIO_ACCESS_KEY` / `MINIO_SECRET_KEY` from `.env` |
| Airflow | http://localhost:8080 | `airflow` / `airflow` (created by `airflow-init`) |
| Metabase | http://localhost:3000 | set up on first run |
| ClickHouse | `localhost:8123` | `default` / `clickhouse` (as in `docker-compose.yml`) |
| Postgres (source) | `localhost:5433` | the `POSTGRES_*` from `.env` |

### 3. CSV into Postgres, then mark the fact tables

```bash
cd src && uv run python -m scripts.load_data && cd ..

docker exec -i postgres_source psql -U postgres -d sales_db < src/generator/add_ingested_at.sql
```

Do not skip the second command: `load_data` recreates the tables with `if_exists="replace"`, so it drops
`_ingested_at`. Without it every table is a full snapshot and the delta layout is never used.

### 4. Postgres into bronze

```bash
cd src && uv run python -m pipelines.bronze.extract_to_bronze && cd ..
```

Output is one line per table:

```
  customers                               99441 rows  bronze/customers/customers.parquet
  orders                                  99471 rows  bronze/dt=2026-11-26/orders/orders.parquet
```

### 5. Create the ClickHouse layers and raw tables

```bash
docker exec -i clickhouse-lakehouse clickhouse-client --password clickhouse --multiquery \
  --query "CREATE DATABASE IF NOT EXISTS raw; CREATE DATABASE IF NOT EXISTS silver; CREATE DATABASE IF NOT EXISTS gold;"

bash src/scripts/apply-raw-ddl.sh
```

The script substitutes the MinIO credentials from `.env` into the placeholders in
`dbt_lake/sql/clickhouse_raw_s3_tables.sql`. Verify ClickHouse can read bronze:

```bash
docker exec clickhouse-lakehouse clickhouse-client --password clickhouse \
  -q "SELECT count() FROM raw.orders"     # expect ~99 500
```

### 6. Build the dbt project

```bash
cd dbt_lake
uv run --group dbt dbt deps --profiles-dir .
uv run --group dbt dbt build --target ch_prod --profiles-dir . --select +tag:gold
```

The leading `+` matters: it selects **ancestors** too. `--select tag:gold` alone would skip the intermediate models
and read whatever happens to be in the database.

Expected: `PASS=73` — 1 seed, 11 views, 5 tables, 56 data tests.

### 7. Point Metabase at `gold`

Admin → Databases → ClickHouse → **Database name**: `gold` → Save → Sync database schema.

---

## Running the pipeline in Airflow

Unpause `medallion_pipeline` and trigger a run for the current logical date:

```bash
docker compose -f airflow-docker/docker-compose.yaml exec airflow-apiserver \
  airflow dags trigger medallion_pipeline --logical-date 2026-11-26T12:00:00+03:00
```

The DAG does not run dbt unconditionally. Each `bronze` task returns the md5 of the parquet it wrote, `check_data`
compares those hashes with the snapshot from the last successful run (an Airflow `Variable`), and only a difference
sends the run into dbt. **This is why the branch covers every table, not just `orders`:** a change in `products` or
`sellers` alone used to be invisible to the pipeline.

`finish` writes the new snapshot, and it depends on the dbt tasks — so if dbt fails, the state is not updated and the
next run retries instead of silently skipping.

To see the incremental path end to end, generate data for a day and run twice:

```bash
# day 1: new rows arrive
cd src && uv run python -m generator.generate --ds 2026-11-30 --rows 10 && cd ..
docker compose -f airflow-docker/docker-compose.yaml exec airflow-apiserver \
  airflow dags trigger medallion_pipeline --logical-date 2026-11-30T12:00:00+03:00

# day 2: nothing new — dbt is skipped
```

Use a logical date in the past. Airflow keeps one run per logical date, and a date in the future can collide with the
scheduler.

Pools: `bronze_extract` = 3 slots (three extracts at a time), `clickhouse` = 1 (dbt writes must not overlap).

---

## Data quality

56 data tests replace the standalone validation script.

| Test | Where | What it protects |
| --- | --- | --- |
| `not_null`, `unique` | keys of every staging model and of every dimension | no duplicate or missing order / customer / product |
| `relationships` | `order_items → orders / products / sellers` | referential integrity |
| `accepted_values` | `order_status`, `customer_state`, `is_late`, `delay_bucket` | only known values reach a mart |
| `accepted_range` | `item_price`, `freight_amount`, `late_days`, `purchase_days`, `share_low_scores` | no negative money or impossible durations |
| `unique_combination_of_columns` | `(order_id, order_item_id)`, `(order_id, payment_sequential)`, `(customer_state, customer_city)` | composite keys and mart grains |

```bash
cd dbt_lake
uv run --group dbt dbt test --target ch_prod --profiles-dir .            # all tests
uv run --group dbt dbt test --target ch_prod --profiles-dir . --select stg_ch__orders
```

Data tests are the contract for the marts: `mart_geo_analytics` fails if a state/city pair ever appears twice.

CI runs the same lint and `dbt parse` on every push, so a broken `ref()` or a Jinja syntax error is caught without a
warehouse.

---

## Engineering notes

### Why gold is a table and silver is not

The five `gold.*` marts are `MergeTree` tables in ClickHouse. Metabase queries them, so a dashboard never touches
MinIO: it reads columns from local disk, and the cost of a dashboard refresh does not depend on object storage.

`staging` and `intermediate` are views. They add no copies on disk and no heavy `INSERT SELECT` to the build; every
`dbt build` re-reads the parquet files from bronze through them. At this volume (112k order items, ~55 MiB of parquet)
that costs a few seconds, and it keeps the layers consistent by construction: there is no stored copy of silver that
can drift away from bronze.

The trade-off is deliberate, and the switch is cheap. If reads from MinIO become the bottleneck, `dbt_project.yml`
changes `staging` and `intermediate` to `+materialized: table`, silver becomes `MergeTree`, and the marts read local
tables instead of object storage. Nothing else in the project has to change, because the models address each other by
`ref()`, not by physical location.

### Deduplication follows ingestion time, not a business column

A fact can land in more than one `dt=` partition: a re-run of a past day, a corrected row, a backfill. Silver has to
pick one row per key, and the obvious choice — "the most expensive one", which the pandas version used — is arbitrary.
It also silently prefers the *old* value when a correction makes a price lower.

So the raw tables carry `_ingested_at` (projected from the parquet file into the S3 table schema) and staging keeps
the row with the highest `_ingested_at`, with `NULL`s losing to any dated row:

```sql
order by _ingested_at desc nulls last
limit 1 by (order_id, order_item_id)
```

### Business-logic bugs found during the migration

The pandas version had four defects. All are fixed in dbt, in a way that keeps downstream column names stable except
where the old name described the wrong thing.

| Old | New | Why |
| --- | --- | --- |
| `avg_order_value` held `min(order_purchase_timestamp)` | `first_order_at` + `last_order_at` | the column was a date, not money |
| `avg_freiht_cost` | `avg_freight_cost` | typo |
| `customer_zip_code_prefix` overwritten by its hash | `zip_code_hash`, original not projected | destroyed the source value; the hash is a mask, not an anonymiser |
| two hard-coded category translations in Python | `seeds/category_translations_extra.csv` | data belongs in data |

### Compatibility for BI

Renaming columns breaks dashboards, so there were two options: fix the Metabase cards, or keep a compatibility view in
`default` that re-aliases the new names to the old ones. The cards were fixed — with three dashboards the view would
be more code than the fix. `src/scripts/reconcile.sh` compares a mart before and after a refactor, and
`src/scripts/verify-dbt.sh` runs the post-build checks described below.

---

## Verification

After a build, four things should hold:

```bash
# 1. Layers exist with the expected engines
docker exec clickhouse-lakehouse clickhouse-client --password clickhouse -q "
SELECT database, engine, count() FROM system.tables
WHERE database IN ('silver','gold') GROUP BY database, engine"

# 2. No columns with a dot in the name (a sign of a stale model version)
docker exec clickhouse-lakehouse clickhouse-client --password clickhouse -q "
SELECT database, table, name FROM system.columns
WHERE database IN ('silver','gold') AND name LIKE '%.%'"

# 3. Facts are read from every partition, not from one file
docker exec clickhouse-lakehouse clickhouse-client --password clickhouse -q "
SELECT uniqExact(_path) FROM raw.orders"

# 4. Idempotency: run the build twice, row counts must not change
bash src/scripts/verify-dbt.sh
```

Row counts were reconciled against the legacy Parquet marts to within 0.001%.

---

## Known limitations

- **`dt` follows UTC, not Moscow time.** `ds` comes from the logical date, and `_ingested_at::date` is evaluated in the
  Postgres session timezone. The pipeline is internally consistent, but a run scheduled at 00:30 MSK is labelled with
  the previous UTC date. Fixing it means deciding on one calendar and re-partitioning.
- **The bronze prefix is doubled**: the bucket is `bronze` and the key starts with `bronze/`, so the S3 path reads
  `bronze/bronze/dt=...`.
- **`metabase` is still on `:latest`**. The other images are pinned.
- **No source freshness** on the S3 tables: `dbt source freshness` needs queryable timestamps, and `raw.*` is stateless.
- **`dbt docs` is generated but not published**: the search index is only available locally after `dbt docs generate`.
- **Single-node ClickHouse.** Nothing here is a cluster, and the memory limits in `clickhouse-low-mem.xml` are sized for
  a laptop.

---

## Dataset

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) — ~100 000
orders, 2016–2018, 9 relational CSV files. The CSVs are not committed: download them from Kaggle and put them in
`data_csv/`.
