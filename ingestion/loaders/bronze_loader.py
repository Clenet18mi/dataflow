# ingestion/loaders/bronze_loader.py

import hashlib
import json
from datetime import datetime
from typing import Iterator, Dict, Any, List, Optional
import sqlalchemy as sa
from sqlalchemy import text
from ingestion.utils.logger import get_logger
from ingestion.utils.schema_validator import SchemaValidator
import os

class BronzeLoader:
    """
    Loads raw data into the Bronze layer.
    Adds metadata for traceability and handles quarantine for invalid records.
    """

    def __init__(self, source_name: str, db_url: Optional[str] = None):
        self.source_name = source_name
        if not db_url:
            user = os.getenv("POSTGRES_USER", "dataflow")
            password = os.getenv("POSTGRES_PASSWORD", "changeme")
            db = os.getenv("POSTGRES_DB", "datawarehouse")
            host = os.getenv("POSTGRES_HOST", "localhost")
            db_url = f"postgresql://{user}:{password}@{host}/{db}"
            
        self.engine = sa.create_engine(db_url)
        self.logger = get_logger(f"loader.bronze.{source_name}")

    def _compute_hash(self, record: Dict[str, Any]) -> str:
        """Computes MD5 hash of the record for deduplication."""
        record_str = json.dumps(record, sort_keys=True, default=str)
        return hashlib.md5(record_str.encode()).hexdigest()

    def load_with_quarantine(
        self, 
        records: Iterator[Dict[str, Any]], 
        target_table: str, 
        run_id: str,
        validator: Optional[SchemaValidator] = None
    ) -> Dict[str, int]:
        """
        Separates valid and invalid records. 
        Valid records go to raw schema, invalid to quarantine schema.
        """
        valid_batch = []
        rejected_batch = []
        
        counts = {"loaded": 0, "rejected": 0}
        batch_size = 1000
        
        for record in records:
            errors = validator.validate(record) if validator else []
            
            if errors:
                rejected_record = {
                    **record,
                    "_rejection_reason": "; ".join(errors),
                    "_rejected_at": datetime.utcnow().isoformat(),
                    "_run_id": run_id,
                    "_source_name": self.source_name
                }
                rejected_batch.append(rejected_record)
            else:
                enriched_record = {
                    **record,
                    "_ingested_at": datetime.utcnow().isoformat(),
                    "_source_name": self.source_name,
                    "_run_id": run_id,
                    "_row_hash": self._compute_hash(record)
                }
                valid_batch.append(enriched_record)
                
            # Periodic flush
            if len(valid_batch) >= batch_size:
                self._bulk_insert(valid_batch, f"raw.raw_{target_table}")
                counts["loaded"] += len(valid_batch)
                valid_batch = []
                
            if len(rejected_batch) >= batch_size:
                self._bulk_insert(rejected_batch, f"quarantine.raw_{target_table}")
                counts["rejected"] += len(rejected_batch)
                rejected_batch = []
                
        # Final flush
        if valid_batch:
            self._bulk_insert(valid_batch, f"raw.raw_{target_table}")
            counts["loaded"] += len(valid_batch)
            
        if rejected_batch:
            self._bulk_insert(rejected_batch, f"quarantine.raw_{target_table}")
            counts["rejected"] += len(rejected_batch)
            
        if counts["rejected"] > 0:
            total = counts["loaded"] + counts["rejected"]
            self.logger.warning(
                f"Quarantine: {counts['rejected']} records rejected "
                f"({counts['rejected'] / total:.1%})"
            )
            
        return counts

    def _bulk_insert(self, records: List[Dict[str, Any]], table_path: str):
        """Performs a bulk insert into PostgreSQL."""
        if not records:
            return
            
        # Use pandas for efficient bulk insert (to_sql)
        import pandas as pd
        df = pd.DataFrame(records)
        schema, table = table_path.split('.')
        
        df.to_sql(
            table, 
            self.engine, 
            schema=schema, 
            if_exists='append', 
            index=False,
            method='multi',
            chunksize=1000
        )
