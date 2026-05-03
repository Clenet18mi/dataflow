import logging
import json
import os
from datetime import datetime

class JsonFormatter(logging.Formatter):
    def format(self, record):
        log_record = {
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "source": record.name,
            "message": record.getMessage(),
        }
        if hasattr(record, "run_id"):
            log_record["run_id"] = record.run_id
        if record.exc_info:
            log_record["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_record)

def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    
    # Éviter d'ajouter plusieurs handlers si le logger existe déjà
    if not logger.handlers:
        handler = logging.StreamHandler()
        log_format = os.getenv("LOG_FORMAT", "pretty")
        
        if log_format == "json":
            handler.setFormatter(JsonFormatter())
        else:
            formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
            handler.setFormatter(formatter)
            
        logger.addHandler(handler)
    
    return logger
