"""Extract Postgres tables into the bronze layer of MinIO as Parquet.

Tables that have an ``_ingested_at`` column in Postgres are written as one
delta per logical date under ``bronze/dt=<ds>/<table>/``; every other table is
written as a full snapshot to ``bronze/<table>/<table>.parquet``.

Run from the ``src/`` directory:

    cd src && uv run python -m pipelines.bronze.extract_to_bronze
    cd src && uv run python -m pipelines.bronze.extract_to_bronze --dt 2026-11-26

Prints one line per table and returns rows / key / md5 for each of them, which
is what the DAG uses to decide whether anything changed since the last run.
"""

import argparse
import hashlib
import os
import tempfile
from datetime import date
from itertools import chain

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import create_engine, text

from clients import ensure_bucket_exists, s3_client
from config import settings

CHUNK_SIZE = 50_000
ROW_GROUP_SIZE = 100_000


ALL_TABLES = [
    "customers",
    # "geolocation",
    "order_items",
    "order_payments",
    "order_reviews",
    "orders",
    "products",
    "sellers",
    "product_category_name_translation",
]


def _incremental_tables(engine) -> set[str]:
    """Tables that have an _ingested_at column -> loaded as daily deltas.

    Detected from the database, not hardcoded: to make a table incremental,
    add an _ingested_at column to it in Postgres and the extract picks it
    up automatically. Tables without the column are dumped in full.
    """
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT table_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND column_name = '_ingested_at'"
            )
        ).all()
    return {row[0] for row in rows}


def _md5_file(path: str) -> str:
    """Content fingerprint of the parquet file, used to detect real changes.

        Read in 1 MiB blocks so a large table does not have to fit in memory.
        The file is on local disk at this point; no extra request to S3 is needed.
        """
    digest = hashlib.md5()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(block)
        return digest.hexdigest()


def _write_table_chunked(
    engine, table: str, dt: str | None = None, incremental: bool = False
) -> tuple[str | None, int]:
    """Write one table to a temporary parquet file, in chunks.

        Returns (path, rows). For an incremental table with no rows for this date
        it returns (None, 0) and writes nothing at all: an empty parquet file would
        only add a useless object to the bucket.

        A full snapshot that turns out to be empty raises instead. That means the
        source table is broken or the load was never run, not that the day was
        quiet, and uploading an empty file would hide it.
        """
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        tmp_path = tmp.name

    try:
        with engine.connect().execution_options(stream_results=True) as conn:
            if incremental:
                query = text(
                    f'SELECT * FROM "{table}" WHERE _ingested_at::date = CAST(:dt AS date)'
                )
                params: dict | None = {"dt": dt}
            else:
                query = text(f'SELECT * FROM "{table}"')
                params = None

            chunks = pd.read_sql(
                query,
                conn,
                params=params,
                chunksize=CHUNK_SIZE,
            )

            first = next(chunks, None)

            if first is None or len(first) == 0:
                if incremental:
                    print(f" no new rows for '{table}' on {dt} — skipping")
                    os.unlink(tmp_path)
                    return None, 0
                raise RuntimeError(f"Table '{table}' is empty — nothing to write")

            schema = pa.Table.from_pandas(first, preserve_index=False).schema
            writer = pq.ParquetWriter(tmp_path, schema, compression="snappy")

            try:
                total = 0
                for i, chunk in enumerate(chain([first], chunks), start=1):

                    arrow = pa.Table.from_pandas(chunk, preserve_index=False).cast(
                        schema
                    )
                    writer.write_table(arrow, row_group_size=ROW_GROUP_SIZE)

                    total += len(chunk)
                    print(f"  chunk {i}: +{len(chunk)} rows (total {total})")
            finally:
                writer.close()
    except Exception:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise

    return tmp_path, total


def extract_to_bronze(tables: list[str] | None = None, dt: str | None = None) -> list[dict]:
    """Extract tables into bronze and describe what was written.

        ``dt`` is the logical date for incremental tables; it defaults to today and
        also becomes the ``dt=`` partition name. An unknown table name raises
        instead of being skipped, so a typo cannot silently drop a table from the
        pipeline.

        Returns one dict per table: {"table", "rows", "key", "md5"}. ``key`` and
        ``md5`` are None when an incremental table had no new rows for ``dt``.
        """
    if dt is None:
        dt = date.today().isoformat()

    if tables is None:
        tables = ALL_TABLES
    else:
        unknown = set(tables) - set(ALL_TABLES)
        if unknown:
            raise ValueError(f"Unknown table(s): {', '.join(sorted(unknown))}")

    tables = tables or ALL_TABLES

    if not all(
        [
            settings.DB_USER,
            settings.DB_PASSWORD,
            settings.DB_HOST,
            settings.DB_PORT,
            settings.DB_NAME,
            settings.MINIO_ENDPOINT,
            settings.MINIO_ACCESS_KEY,
            settings.MINIO_SECRET_KEY,
        ]
    ):
        raise ValueError("Error: Missing required environment variables in .env file.")

    engine = create_engine(settings.DATABASE_URL)
    try:
        incremental = _incremental_tables(engine)

        print("--- Starting extraction pipeline to MinIO (Bronze layer) ---")
        print(f"Incremental tables (daily deltas): {sorted(incremental) or 'none'}")

        ensure_bucket_exists(settings.BRONZE_BUCKET)

        results = _extract_all(engine, tables, incremental, dt)
    finally:
        engine.dispose()

    print("=== Extraction to Bronze Layer Completed Successfully! ===")
    return results


def _extract_all(
    engine, tables: list[str], incremental: set[str], dt: str
) -> list[dict]:
    """Extract, upload and describe every requested table.

        Kept separate from ``extract_to_bronze`` so the engine is closed in a
        ``finally`` and the summary line is never printed for a failed run.
        """
    results: list[dict] = []

    for table in tables:
        print(f"Extracting table '{table}' from Postgres...")

        is_incremental = table in incremental
        tmp_path, rows = _write_table_chunked(
            engine, table, dt=dt, incremental=is_incremental
        )

        if tmp_path is None:
            results.append({"table": table, "rows": 0, "key": None, "md5": None})
            continue

        if is_incremental:
            s3_key = f"bronze/dt={dt}/{table}/{table}.parquet"
        else:
            s3_key = f"bronze/{table}/{table}.parquet"

        md5 = _md5_file(tmp_path)

        try:
            print(
                f"Uploading {rows} records to MinIO S3 path: "
                f" '{settings.BRONZE_BUCKET}/{s3_key}'..."
            )
            with open(tmp_path, "rb") as f:
                s3_client.upload_fileobj(f, settings.BRONZE_BUCKET, s3_key)
        finally:
            os.unlink(tmp_path)

        print(f"✓ Successfully stored '{table}' in Bronze layer.\n")
        results.append({"table": table, "rows": rows, "key": s3_key, "md5": md5})

    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Extract tables from Postgres into Bronze layer as Parquet"
    )
    parser.add_argument(
        "--table",
        action="append",
        dest="tables",
        metavar="TABLE",
        help="table to extract (repeatable: --table orders --table order_items); "
        "omit to extract all nine",
    )
    parser.add_argument(
        "--dt",
        help="logical date for incremental tables, YYYY-MM-DD (default: today)",
    )
    args = parser.parse_args()

    extract_to_bronze(args.tables, dt=args.dt)
