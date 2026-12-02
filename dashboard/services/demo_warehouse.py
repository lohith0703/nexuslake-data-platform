import duckdb
import pandas as pd

from dashboard.services.settings import DEMO_DIR


def query_demo(sql: str) -> pd.DataFrame:
    with duckdb.connect(":memory:") as connection:
        connection.execute("SET threads = 2")
        connection.execute("SET memory_limit = '256MB'")

        connection.execute("CREATE SCHEMA gold")

        for path in sorted(DEMO_DIR.glob("*.parquet")):
            table = path.stem

            if table in {"quarantine", "pipeline_runs", "pipeline_tasks"}:
                continue

            source = str(path.resolve()).replace("'", "''")

            connection.execute(
                f"CREATE VIEW gold.{table} AS "
                f"SELECT * FROM read_parquet('{source}')"
            )

        sql = sql.replace("NEXUSLAKE.GOLD.", "gold.")
        sql = sql.replace("nexuslake.gold.", "gold.")

        frame = connection.execute(sql).fetchdf()
        frame.columns = frame.columns.str.lower()

        return frame
