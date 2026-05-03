# ingestion/pipelines/orders_pipeline.py

import os
import uuid
from datetime import datetime
from ingestion.connectors.postgres_connector import PostgresConnector
from ingestion.loaders.bronze_loader import BronzeLoader
from ingestion.utils.watermark import WatermarkManager
from ingestion.utils.schema_validator import SchemaValidator
from ingestion.utils.logger import get_logger

# Schema definition for orders
ORDER_SCHEMA = {
    "order_id": {"type": str, "required": True},
    "customer_id": {"type": str, "required": True},
    "created_at": {"type": str, "required": True},
    "updated_at": {"type": str, "required": True},
    "status": {"type": str, "required": False},
    "total_amount": {"type": (int, float), "required": False},
    "currency": {"type": str, "required": False},
    "shipping_country": {"type": str, "required": False},
}

def run_orders_pipeline():
    logger = get_logger("pipeline.orders")
    run_id = str(uuid.uuid4())
    source_name = "postgres_orders"
    
    # Configuration
    source_url = os.getenv("ORDERS_DB_URL") # Should be set in .env
    if not source_url:
        logger.error("ORDERS_DB_URL not set")
        return

    # Initialize components
    watermark_manager = WatermarkManager()
    connector = PostgresConnector(source_url, source_name)
    loader = BronzeLoader(source_name)
    validator = SchemaValidator(ORDER_SCHEMA)
    
    try:
        # 1. Get last watermark
        last_watermark = watermark_manager.get_last_watermark(source_name)
        
        # 2. Extract
        logger.info(f"Extracting orders since {last_watermark}")
        records = connector.extract_with_retry(
            table_name="orders", 
            watermark_col="updated_at", 
            last_watermark=last_watermark
        )
        
        # 3. & 4. Validate and Load to Bronze
        counts = loader.load_with_quarantine(
            records=records, 
            target_table="orders", 
            run_id=run_id,
            validator=validator
        )
        
        # 5. Update watermark (if we have data)
        # Note: In a real scenario, we'd find the max updated_at from records
        # For simplicity, we use NOW() or the latest processed
        if counts["loaded"] > 0:
            watermark_manager.update_watermark(source_name, datetime.utcnow())
            
        logger.info(f"Pipeline finished: {counts['loaded']} loaded, {counts['rejected']} rejected")
        
    except Exception as e:
        logger.error(f"Pipeline failed: {str(e)}")
        raise e

if __name__ == "__main__":
    from dotenv import load_dotenv
    load_dotenv()
    run_orders_pipeline()
