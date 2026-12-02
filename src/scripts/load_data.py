from __future__ import annotations

from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine

from config import settings

DATA_DIR = Path(__file__).resolve().parents[2] / "data_csv"


def table_name(file_name: str) -> str:
    return (
        file_name.replace("olist_", "").replace("_dataset.csv", "").replace(".csv", "")
    )


def main() -> int:
    files = sorted(DATA_DIR.glob("*.csv"))
    if not files:
        print(f"no CSV files in {DATA_DIR}")
        print("download the Olist dataset from Kaggle and put the 9 CSVs there")
        return 1

    engine = create_engine(settings.DATABASE_URL)
    try:
        for path in files:
            table = table_name(path.name)
            frame = pd.read_csv(path)
            frame.to_sql(table, engine, if_exists="replace", index=False)
            print(f"  {table:<32} {len(frame):>7} rows")
    finally:
        engine.dispose()

    print(f"loaded {len(files)} tables into {settings.DB_NAME}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
