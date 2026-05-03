import paramiko
from ingestion.connectors.base_connector import BaseConnector
from ingestion.utils.logger import get_logger

logger = get_logger("sftp_connector")

class SFTPConnector(BaseConnector):
    def __init__(self, host, port, username, password, **kwargs):
        super().__init__(**kwargs)
        self.host = host
        self.port = port
        self.username = username
        self.password = password

    def extract(self, remote_path):
        logger.info(f"Connexion SFTP : {self.host}")
        transport = paramiko.Transport((self.host, self.port))
        transport.connect(username=self.username, password=self.password)
        sftp = paramiko.SFTPClient.from_transport(transport)
        
        with sftp.open(remote_path, 'r') as f:
            content = f.read().decode('utf-8')
        
        sftp.close()
        transport.close()
        return content
