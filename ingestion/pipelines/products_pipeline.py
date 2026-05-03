# ingestion/pipelines/products_pipeline.py

import os
import uuid
from ingestion.connectors.csv_connector import CsvConnector
from ingestion.loaders.bronze_loader import BronzeLoader
from ingestion.utils.logger import get_logger
from ingestion.utils.schema_validator import SchemaValidator

PRODUCT_SCHEMA = {
    "product_id": {"type": str, "required": True},
    "name": {"type": str, "required": True},
    "category": {"type": str, "required": False},
    "price": {"type": (int, float), "required": False},
    "stock_quantity": {"type": int, "required": False},
}

def run_products_pipeline():
    logger = get_logger("pipeline.products")
    run_id = str(uuid.uuid4())
    source_name = "csv_products"
    
    file_path = os.getenv("PRODUCTS_CSV_PATH", "data/products.csv")
    if not os.path.exists(file_path):
        logger.error(f"Products CSV not found at {file_path}")
        return

    connector = CsvConnector(source_name)
    loader = BronzeLoader(source_name)
    validator = SchemaValidator(PRODUCT_SCHEMA)
    
    try:
        logger.info(f"Extracting products from {file_path}")
        records = connector.extract_with_retry(file_path=file_path)
        
        counts = loader.load_with_quarantine(
            records=records, 
            target_table="products", 
            run_id=run_id,
            validator=validator
        )
        
        logger.info(f"Pipeline finished: {counts['loaded']} loaded, {counts['rejected']} rejected")
        
    except Exception as e:
        logger.error(f"Pipeline failed: {str(e)}")
        raise e

if __name__ == "__main__":
    from dotenv import load_dotenv
    load_dotenv()
    run_products_pipeline()
