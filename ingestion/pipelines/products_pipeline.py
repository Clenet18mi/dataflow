import uuid
from ingestion.connectors.csv_connector import CSVConnector
from ingestion.loaders.bronze_loader import BronzeLoader
from ingestion.utils.logger import get_logger

logger = get_logger("products_pipeline")

def run_products_pipeline():
    run_id = str(uuid.uuid4())
    logger.info(f"Starting products pipeline, run_id: {run_id}")
    
    # Extract
    connector = CSVConnector(file_path="data/products.csv")
    data = connector.extract_with_retry()
    
    # Load
    loader = BronzeLoader("products", run_id)
    valid_count, _ = loader.load_with_quarantine(data)
    
    logger.info(f"Pipeline finished. Loaded {valid_count} products.")

if __name__ == "__main__":
    run_products_pipeline()
