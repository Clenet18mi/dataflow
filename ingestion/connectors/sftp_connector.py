# ingestion/connectors/sftp_connector.py

import paramiko
import os
from typing import Iterator, Dict, Any, List
from ingestion.connectors.base_connector import BaseConnector
import io
import pandas as pd

class SftpConnector(BaseConnector):
    """
    Connector for extracting data from an SFTP server.
    """

    def __init__(self, host: str, username: str, password: Optional[str] = None, 
                 port: int = 22, **kwargs):
        super().__init__("sftp", **kwargs)
        self.host = host
        self.username = username
        self.password = password
        self.port = port
        self.client = None

    def _get_client(self):
        if not self.client:
            self.client = paramiko.SSHClient()
            self.client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            self.client.connect(
                hostname=self.host,
                port=self.port,
                username=self.username,
                password=self.password
            )
        return self.client.open_sftp()

    def extract(self, remote_dir: str, file_pattern: str) -> Iterator[Dict[str, Any]]:
        """
        Lists files in remote_dir matching file_pattern and extracts their content.
        This example assumes CSV files.
        """
        sftp = self._get_client()
        files = [f for f in sftp.listdir(remote_dir) if f.startswith(file_pattern)]
        
        for filename in sorted(files):
            self.logger.info(f"Processing remote file: {filename}")
            remote_path = os.path.join(remote_dir, filename)
            
            with sftp.open(remote_path, "r") as f:
                content = f.read()
                # Use pandas to read from memory buffer
                df = pd.read_csv(io.BytesIO(content))
                df = df.where(pd.notnull(df), None)
                for _, row in df.iterrows():
                    yield row.to_dict()
            
            # Optional: move file to "processed" folder
            # sftp.rename(remote_path, os.path.join(remote_dir, "processed", filename))

    def __del__(self):
        if self.client:
            self.client.close()
