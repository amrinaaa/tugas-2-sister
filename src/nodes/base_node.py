# File: src/nodes/base_node.py (FINAL FIX)
from aiohttp import web
import redis.asyncio as aioredis
import asyncio
import logging
from collections import defaultdict # Kritis untuk commit_waiters

from src.utils.config import Config
from src.utils.metrics import Metrics
from src.communication.failure_detector import FailureDetector


class BaseNode:
    def __init__(self, node_type):
        self.config = Config()
        self.node_type = node_type
        
        # INISIALISASI KRITIS: Atribut Dasar
        self.node_id = self.config.NODE_ID
        self.node_port = self.config.NODE_PORT
        self.log = logging.getLogger(f"{node_type}-{self.node_id}")
        self.metrics = Metrics(self.node_id)
        
        # Redis Connection
        self.redis = aioredis.Redis(
            host=self.config.REDIS_HOST, port=self.config.REDIS_PORT, decode_responses=True
        )

        # Daftar peers Raft/Cluster
        self.peers = self.config.get_raft_peers() 
        
        # Inisialisasi Failure Detector
        self.failure_detector = FailureDetector(self.node_id, self.redis, self.peers)
        
        # Mekanisme Raft/Generic Events
        # Dulu: self.message_received_event
        self.election_timer_event = asyncio.Event() 
        self.commit_waiters = defaultdict(asyncio.Event) 

        self.app = web.Application()
        self.setup_routes()

    def setup_routes(self):
        # Tambahkan rute dasar
        self.app.add_routes([
            web.get('/health', self.health_check),
            web.get('/failed_peers', self.failed_peers_check),
        ])
        
    async def health_check(self, request):
        response_data = {
            "node_id": self.node_id, 
            "status": "running", 
            "type": self.node_type
        }
        
        # PERBAIKAN: Tambahkan status Raft jika node memiliki atribut 'raft'
        if hasattr(self, 'raft'):
            # self.raft adalah RaftNode yang memiliki role dan leader_id
            response_data['raft_role'] = self.raft.role
            response_data['raft_leader_id'] = self.raft.leader_id

        return web.json_response(response_data)
    
    async def failed_peers_check(self, request):
        failed_list = list(self.failure_detector.get_failed_nodes())
        return web.json_response({"node_id": self.node_id, "failed_peers": failed_list})


    async def start(self):
        self.log.info(f"Starting {self.node_type} node {self.node_id} on port {self.node_port}")
        
        # 1. Jalankan Failure Detector
        asyncio.create_task(self.failure_detector.start())
        
        # 2. Jalankan server HTTP aiohttp
        runner = web.AppRunner(self.app)
        await runner.setup()
        
        site = web.TCPSite(runner, '0.0.0.0', self.node_port) 
        await site.start()

        # 3. Jalankan loop kustom node (Raft, Queue recovery, dll.)
        if hasattr(self, 'run_loop'):
            asyncio.create_task(self.run_loop())
        
        # Jaga agar main task tetap berjalan
        while True:
            await asyncio.sleep(3600)