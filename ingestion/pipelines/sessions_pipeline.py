import uuid
import os
from ingestion.connectors.rest_api_connector import RestAPIConnector
from ingestion.loaders.bronze_loader import BronzeLoader
from ingestion.utils.logger import get_logger

logger = get_logger("sessions_pipeline")

def run_sessions_pipeline():
    run_id = str(uuid.uuid4())
    logger.info(f"Starting sessions pipeline, run_id: {run_id}")
    
    # Extract
    token = os.getenv("API_TOKEN", "fake_token")
    connector = RestAPIConnector(base_url="http://api.mock.com", token=token)
    data = connector.extract_with_retry(endpoint="sessions")
    
    # Load
    loader = BronzeLoader("sessions", run_id)
    valid_count, _ = loader.load_with_quarantine(data)
    
    logger.info(f"Pipeline finished. Loaded {valid_count} sessions.")

if __name__ == "__main__":
    run_sessions_pipeline()
