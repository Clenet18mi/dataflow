import pandas as pd
from ingestion.connectors.base_connector import BaseConnector
from ingestion.utils.logger import get_logger

logger = get_logger("csv_connector")

class CSVConnector(BaseConnector):
    def __init__(self, file_path, sep=',', **kwargs):
        super().__init__(**kwargs)
        self.file_path = file_path
        self.sep = sep

    def extract(self, **kwargs):
        logger.info(f"Lecture du fichier CSV : {self.file_path}")
        df = pd.read_csv(self.file_path, sep=self.sep)
        return df.to_dict(orient='records')
