from abc import ABC, abstractmethod
import time
from ingestion.utils.logger import get_logger

logger = get_logger("base_connector")

class BaseConnector(ABC):
    def __init__(self, max_retries=3, backoff_factor=2):
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor

    @abstractmethod
    def extract(self, **kwargs):
        pass

    def extract_with_retry(self, **kwargs):
        retries = 0
        while retries < self.max_retries:
            try:
                return self.extract(**kwargs)
            except Exception as e:
                retries += 1
                wait = self.backoff_factor ** retries
                logger.warning(f"Tentative {retries}/{self.max_retries} échouée. Attente {wait}s. Erreur: {e}")
                if retries == self.max_retries:
                    logger.error("Nombre max de tentatives atteint.")
                    raise
                time.sleep(wait)
