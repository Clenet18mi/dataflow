# ingestion/connectors/base_connector.py

from abc import ABC, abstractmethod
from typing import Iterator, Dict, Any, Optional
import time
from ingestion.utils.logger import get_logger

class BaseConnector(ABC):
    """
    Abstract base class for all data source connectors.
    Implements automatic retry logic with exponential backoff.
    """

    def __init__(self, source_name: str, max_retries: int = 3, backoff_factor: float = 2.0):
        self.source_name = source_name
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.logger = get_logger(f"connector.{source_name}")

    @abstractmethod
    def extract(self, **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Extracts data from the source. 
        Must be implemented by subclasses. Returns a generator of dicts.
        """
        pass

    def extract_with_retry(self, **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Wraps the extract() method with automatic retry and exponential backoff.
        """
        for attempt in range(self.max_retries):
            try:
                self.logger.info(f"Starting extraction (attempt {attempt + 1}/{self.max_retries})")
                yield from self.extract(**kwargs)
                self.logger.info("Extraction completed successfully")
                return
            except Exception as e:
                wait_time = self.backoff_factor ** attempt
                self.logger.error(
                    f"Attempt {attempt + 1} failed: {str(e)}. "
                    f"Retrying in {wait_time}s..."
                )
                if attempt == self.max_retries - 1:
                    self.logger.critical(f"All {self.max_retries} attempts failed for {self.source_name}")
                    raise e
                time.sleep(wait_time)
