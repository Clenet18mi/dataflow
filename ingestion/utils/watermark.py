from datetime import datetime
from sqlalchemy import create_engine, text
import os
from ingestion.utils.logger import get_logger

logger = get_logger("watermark")

# URL de connexion DB depuis env (format SQLAlchemy)
DB_URL = os.getenv("DATABASE_URL", "postgresql://dataflow:changeme@localhost:5432/datawarehouse")
engine = create_engine(DB_URL)

def get_last_watermark(source: str) -> datetime:
    query = text("SELECT last_watermark FROM metadata.ingestion_watermarks WHERE source_name = :source")
    with engine.connect() as conn:
        result = conn.execute(query, {"source": source}).fetchone()
    
    if result:
        return result[0]
    return datetime(2025, 1, 1)

def update_watermark(source: str, new_watermark: datetime) -> None:
    query = text("""
        UPDATE metadata.ingestion_watermarks 
        SET last_watermark = :wm, updated_at = CURRENT_TIMESTAMP 
        WHERE source_name = :source
    """)
    with engine.begin() as conn:
        conn.execute(query, {"wm": new_watermark, "source": source})
    logger.info(f"Watermark mis à jour pour {source} à {new_watermark}")
