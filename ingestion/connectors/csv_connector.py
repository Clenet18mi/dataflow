# ingestion/connectors/csv_connector.py

import pandas as pd
from typing import Iterator, Dict, Any, Optional
from ingestion.connectors.base_connector import BaseConnector

class CsvConnector(BaseConnector):
    """
    Connector for reading CSV files.
    """

    def __init__(self, source_name: str, **kwargs):
        super().__init__(source_name, **kwargs)

    def extract(self, file_path: str, sep: str = ',', encoding: str = 'utf-8') -> Iterator[Dict[str, Any]]:
        """
        Reads a CSV file and yields records as dicts.
        Uses pandas chunking for memory efficiency.
        """
        try:
            # Use chunks to handle large files
            chunks = pd.read_csv(file_path, sep=sep, encoding=encoding, chunksize=1000)
            for chunk in chunks:
                # Convert NaN to None for SQL compatibility
                chunk = chunk.where(pd.notnull(chunk), None)
                for _, row in chunk.iterrows():
                    yield row.to_dict()
        except Exception as e:
            self.logger.error(f"Error reading CSV {file_path}: {str(e)}")
            raise e
