# ingestion/pipelines/sessions_pipeline.py

import os
import uuid
from datetime import datetime
from ingestion.connectors.rest_api_connector import RestApiConnector
from ingestion.loaders.bronze_loader import BronzeLoader
from ingestion.utils.logger import get_logger
from ingestion.utils.schema_validator import SchemaValidator

SESSION_SCHEMA = {
    "session_id": {"type": str, "required": True},
    "user_id": {"type": str, "required": True},
    "started_at": {"type": str, "required": True},
    "ended_at": {"type": str, "required": True},
    "device_type": {"type": str, "required": False},
    "source": {"type": str, "required": False},
}

def run_sessions_pipeline():
    logger = get_logger("pipeline.sessions")
    run_id = str(uuid.uuid4())
    source_name = "api_sessions"
    
    api_url = os.getenv("SESSIONS_API_URL")
    if not api_url:
        logger.error("SESSIONS_API_URL not set")
        return

    connector = RestApiConnector(api_url, source_name)
    loader = BronzeLoader(source_name)
    validator = SchemaValidator(SESSION_SCHEMA)
    
    try:
        logger.info("Extracting sessions from API")
        records = connector.extract_with_retry(endpoint="/sessions", pagination_type="offset")
        
        counts = loader.load_with_quarantine(
            records=records, 
            target_table="sessions", 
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
    run_sessions_pipeline()
