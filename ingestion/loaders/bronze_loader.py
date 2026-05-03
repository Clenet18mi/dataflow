import hashlib
import json
import uuid
from datetime import datetime
from sqlalchemy import create_engine, text
import os
from ingestion.utils.logger import get_logger

logger = get_logger("bronze_loader")
DB_URL = os.getenv("DATABASE_URL", "postgresql://dataflow:changeme@localhost:5432/datawarehouse")
engine = create_engine(DB_URL)

class BronzeLoader:
    def __init__(self, source_name: str, run_id: str):
        self.source_name = source_name
        self.run_id = run_id

    def _generate_row_hash(self, data: dict) -> str:
        return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()

    def load_with_quarantine(self, data_list: list, validator=None):
        valid_rows = []
        quarantine_rows = []

        for row in data_list:
            rejection_reason = None
            if validator:
                errors = validator.validate(row)
                if errors:
                    rejection_reason = "; ".join(errors)
            
            if rejection_reason:
                quarantine_rows.append({**row, "_rejection_reason": rejection_reason})
            else:
                valid_rows.append({
                    **row,
                    "_ingested_at": datetime.utcnow(),
                    "_source_name": self.source_name,
                    "_run_id": self.run_id,
                    "_row_hash": self._generate_row_hash(row)
                })

        self._insert_data("raw", f"raw_{self.source_name}", valid_rows)
        self._insert_data("quarantine", self.source_name, quarantine_rows)
        
        logger.info(f"Loaded {len(valid_rows)} valid rows. Quarantined {len(quarantine_rows)} rows.")
        return len(valid_rows), len(quarantine_rows)

    def _insert_data(self, schema: str, table: str, rows: list):
        if not rows:
            return
        
        # Simple bulk insert implementation
        columns = rows[0].keys()
        query = text(f"INSERT INTO {schema}.{table} ({', '.join(columns)}) VALUES ({', '.join([':'+c for c in columns])})")
        
        with engine.begin() as conn:
            conn.execute(query, rows)
