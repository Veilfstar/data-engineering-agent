from pathlib import Path
import sqlite3

from datalink.builder.pipeline import BuildPipeline
from datalink.config import DataLinkConfig
from datalink.models.datasource import DatasourceConfig, DatasourceType
from sqlalchemy.engine import URL


def main() -> None:
    source = Path("dispatch.sqlite").resolve()
    with sqlite3.connect(source) as connection:
        connection.executescript("""
            CREATE TABLE IF NOT EXISTS routes (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS dispatches (
                id INTEGER PRIMARY KEY, route_id INTEGER NOT NULL REFERENCES routes(id),
                duration_minutes INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO routes VALUES (1,'North'), (2,'South');
            INSERT OR IGNORE INTO dispatches VALUES (1,1,12), (2,2,18), (3,1,14);
        """)
    config = DataLinkConfig(graph_db_path=str(Path("datalink.db").resolve()))
    config.save()
    url = URL.create("sqlite", database=source.as_posix())
    pipeline = BuildPipeline(config)
    try:
        pipeline.add_datasource(DatasourceConfig(type=DatasourceType.DATABASE, connection_string=str(url)))
    finally:
        pipeline.close()


if __name__ == "__main__":
    main()
