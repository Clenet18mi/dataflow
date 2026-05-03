# ingestion/connectors/postgres_connector.py

from typing import Iterator, Dict, Any, Optional
import sqlalchemy as sa
from sqlalchemy import text
from ingestion.connectors.base_connector import BaseConnector

class PostgresConnector(BaseConnector):
    """
    Connector for extracting data from a PostgreSQL source database.
    Supports incremental extraction via watermark.
    """

    def __init__(self, connection_url: str, source_name: str, **kwargs):
        super().__init__(source_name, **kwargs)
        self.engine = sa.create_engine(connection_url, connect_args={'connect_timeout': 10})

    def extract(self, table_name: str, watermark_col: str, last_watermark: Any, batch_size: int = 5000) -> Iterator[Dict[str, Any]]:
        """
        Extracts data incrementally from a table.
        """
        query = text(f"""
            SELECT * FROM {table_name}
            WHERE {watermark_col} > :watermark
            ORDER BY {watermark_col} ASC
        """)
        
        with self.engine.connect() as conn:
            # We use execution_options(stream_results=True) for large datasets if needed
            result_proxy = conn.execution_options(stream_results=True).execute(
                query, {"watermark": last_watermark}
            )
            
            while True:
                batch = result_proxy.fetchmany(batch_size)
                if not batch:
                    break
                for row in batch:
                    yield dict(row._mapping)
