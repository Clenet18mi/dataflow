# ingestion/utils/watermark.py

from datetime import datetime
from typing import Optional
import sqlalchemy as sa
from sqlalchemy import text
from ingestion.utils.logger import get_logger
import os

class WatermarkManager:
    """
    Manages incremental ingestion watermarks stored in metadata table.
    """

    def __init__(self, db_url: Optional[str] = None):
        if not db_url:
            user = os.getenv("POSTGRES_USER", "dataflow")
            password = os.getenv("POSTGRES_PASSWORD", "changeme")
            db = os.getenv("POSTGRES_DB", "datawarehouse")
            host = os.getenv("POSTGRES_HOST", "localhost")
            db_url = f"postgresql://{user}:{password}@{host}/{db}"
            
        self.engine = sa.create_engine(db_url)
        self.logger = get_logger("utils.watermark")

    def get_last_watermark(self, source: str, default_date: datetime = datetime(2025, 1, 1)) -> datetime:
        """
        Retrieves the last processed timestamp for a given source.
        """
        query = text("""
            SELECT last_processed_at 
            FROM metadata.ingestion_watermarks 
            WHERE source_name = :source
        """)
        
        with self.engine.connect() as conn:
            result = conn.execute(query, {"source": source}).fetchone()
            
        if result:
            return result[0]
            
        self.logger.info(f"No watermark found for {source}, using default: {default_date}")
        return default_date

    def update_watermark(self, source: str, new_watermark: datetime) -> None:
        """
        Updates or inserts the watermark for a given source.
        """
        query = text("""
            INSERT INTO metadata.ingestion_watermarks (source_name, last_processed_at, updated_at)
            VALUES (:source, :watermark, NOW())
            ON CONFLICT (source_name) 
            DO UPDATE SET 
                last_processed_at = EXCLUDED.last_processed_at,
                updated_at = NOW()
        """)
        
        with self.engine.connect() as conn:
            conn.execute(query, {"source": source, "watermark": new_watermark})
            conn.commit()
            
        self.logger.info(f"Watermark updated for {source}: {new_watermark}")
