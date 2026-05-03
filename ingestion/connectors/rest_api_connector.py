# ingestion/connectors/rest_api_connector.py

import requests
import time
from typing import Iterator, Dict, Any, Optional
from ingestion.connectors.base_connector import BaseConnector

class RestApiConnector(BaseConnector):
    """
    Generic REST API connector with support for pagination and authentication.
    """

    def __init__(self, base_url: str, source_name: str, auth_token: Optional[str] = None, **kwargs):
        super().__init__(source_name, **kwargs)
        self.base_url = base_url
        self.session = requests.Session()
        if auth_token:
            self.session.headers.update({"Authorization": f"Bearer {auth_token}"})

    def extract(self, endpoint: str, params: Optional[Dict[str, Any]] = None, 
                pagination_type: str = "offset", limit: int = 100) -> Iterator[Dict[str, Any]]:
        """
        Extracts data from an API endpoint with pagination.
        """
        url = f"{self.base_url.rstrip('/')}/{endpoint.lstrip('/')}"
        params = params or {}
        params["limit"] = limit
        
        offset = 0
        while True:
            if pagination_type == "offset":
                params["offset"] = offset
            
            response = self.session.get(url, params=params)
            
            # Raise exception for 4xx/5xx errors to trigger retry logic
            response.raise_for_status()
            
            data = response.json()
            records = data.get("results", []) if isinstance(data, dict) else data
            
            if not records:
                break
                
            for record in records:
                yield record
                
            if len(records) < limit:
                break
                
            offset += len(records)
            # Simple rate limiting
            time.sleep(0.1)
