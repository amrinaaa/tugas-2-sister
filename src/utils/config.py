# File: src/utils/config.py
import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    REDIS_HOST = os.getenv('REDIS_HOST', 'redis')
    REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))
    NODE_ID = int(os.getenv('NODE_ID', 1))
    NODE_PORT = int(os.getenv('NODE_PORT', 8001))
    NODE_TYPE = os.getenv('NODE_TYPE', 'base')
    
    # Raft Configuration
    RAFT_PEERS_STR = os.getenv('RAFT_PEERS', '1:lock-node-1:8001,2:lock-node-2:8002,3:lock-node-3:8003')
    
    # File: src/utils/config.py (Pastikan ini sudah di-save dan di-mount)
    ELECTION_TIMEOUT_MIN = 750  # 0.75 detik
    ELECTION_TIMEOUT_MAX = 1500 # 1.5 detik (Perluasan jitter lagi)
    HEARTBEAT_INTERVAL = 100    # 0.1 detik

    @staticmethod
    def get_raft_peers():
        peers = {}
        for peer_str in Config.RAFT_PEERS_STR.split(','):
            node_id, host, port = peer_str.split(':')
            peers[int(node_id)] = {'host': host, 'port': int(port)}
        return peers