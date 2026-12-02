"""Generate synthetic rows for one logical date, to exercise the delta path.

The four fact tables get ~``rows`` new orders (with items, payments and
reviews) whose ``_ingested_at`` is set to ``ds``. Running the extract and then
the DAG for that date shows the incremental branch: bronze gets a new
``dt=<ds>`` partition and dbt is triggered; running it again for the same date
changes nothing and dbt is skipped.

Run from the ``src/`` directory:

    cd src && uv run python -m generator.generate --ds 2026-11-30 --rows 10
"""
import argparse
from datetime import date
from pathlib import Path

from sqlalchemy import create_engine, text

from config import settings

HERE = Path(__file__).parent

CLEANUP = [
    "DELETE FROM order_reviews WHERE _ingested_at::date = CAST(:ds AS date)",
    "DELETE FROM order_payments WHERE _ingested_at::date = CAST(:ds AS date)",
    "DELETE FROM order_items WHERE _ingested_at::date = CAST(:ds AS date)",
    "DELETE FROM orders WHERE _ingested_at::date = CAST(:ds AS date)",
]

SCRIPTS = [
    "generate_orders.sql",
    "generate_order_items.sql",
    "generate_order_payments.sql",
    "generate_order_reviews.sql",
]


def generate(ds: str | None = None, rows: int = 10, allow_future: bool = False) -> str:
    """Replace the facts for ``ds`` with ~``rows`` freshly generated orders.

        Rows for ``ds`` are deleted first, so the command is repeatable and does not
        pile up duplicates on the same date. Everything runs in one transaction: a
        failure halfway through leaves the previous rows in place.

        Future dates are refused unless ``allow_future`` is set, because a partition
        in the future will never be picked up by a scheduled run and looks like a
        bug later. Returns the date that was written.
        """
    ds = ds or date.today().isoformat()
    if not allow_future and ds > date.today().isoformat():
        raise SystemExit(
            f"refusing to generate future date {ds} (today is {date.today().isoformat()}); "
            "pass --allow-future if you really mean it"
        )
    engine = create_engine(settings.DATABASE_URL)
    try:
        with engine.begin() as conn:
            for stmt in CLEANUP:
                conn.execute(text(stmt), {"ds": ds})
            for name in SCRIPTS:
                conn.execute(text((HERE / name).read_text()), {"ds": ds, "rows": rows})
                print(f"  ran {name}")
    finally:
        engine.dispose()
    print(f"generated ~{rows} orders (+items/payments/reviews) for ds={ds}")
    return ds


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--ds", help="logical date, YYYY-MM-DD (default: today)")
    p.add_argument("--rows", type=int, default=10)
    p.add_argument("--allow-future", action="store_true")
    a = p.parse_args()
    generate(ds=a.ds, rows=a.rows, allow_future=a.allow_future)
