import uuid
from datetime import datetime
from ingestion.connectors.postgres_connector import PostgresConnector
from ingestion.loaders.bronze_loader import BronzeLoader
from ingestion.utils.watermark import get_last_watermark, update_watermark
from ingestion.utils.logger import get_logger

logger = get_logger("orders_pipeline")

def run_orders_pipeline():
    run_id = str(uuid.uuid4())
    logger.info(f"Starting orders pipeline, run_id: {run_id}")
    
    last_wm = get_last_watermark("orders")
    
    # Extract
    connector = PostgresConnector(db_url="postgresql://dataflow:changeme@postgres:5432/datawarehouse")
    query = "SELECT * FROM public.orders WHERE updated_at > :wm"
    data = connector.extract_with_retry(query=query, params={"wm": last_wm})
    
    if not data:
        logger.info("No new data to ingest.")
        return

    # Load
    loader = BronzeLoader("orders", run_id)
    valid_count, quarantined_count = loader.load_with_quarantine(data)
    
    # Update watermark
    new_wm = max(row['updated_at'] for row in data)
    update_watermark("orders", new_wm)
    
    logger.info(f"Pipeline finished. Loaded {valid_count} rows.")

if __name__ == "__main__":
    run_orders_pipeline()
