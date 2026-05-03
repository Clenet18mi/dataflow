from sqlalchemy import create_engine, text
import os
from ingestion.connectors.base_connector import BaseConnector
from ingestion.utils.logger import get_logger

logger = get_logger("postgres_connector")

class PostgresConnector(BaseConnector):
    def __init__(self, db_url, **kwargs):
        super().__init__(**kwargs)
        self.engine = create_engine(db_url)

    def extract(self, query, params=None):
        logger.info("Extraction depuis PostgreSQL")
        with self.engine.connect() as conn:
            result = conn.execute(text(query), params or {})
            return [dict(row._mapping) for row in result]
