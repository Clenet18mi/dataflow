import requests
from ingestion.connectors.base_connector import BaseConnector
from ingestion.utils.logger import get_logger

logger = get_logger("rest_api_connector")

class RestAPIConnector(BaseConnector):
    def __init__(self, base_url, token, **kwargs):
        super().__init__(**kwargs)
        self.base_url = base_url
        self.session = requests.Session()
        self.session.headers.update({"Authorization": f"Bearer {token}"})

    def extract(self, endpoint, params=None):
        url = f"{self.base_url}/{endpoint}"
        logger.info(f"Appel API : {url}")
        response = self.session.get(url, params=params)
        response.raise_for_status()
        return response.json()
