import asyncio
import time
import logging
from src.utils.config import Config

class FailureDetector:
    def __init__(self, node_id, redis_client, peers):
        self.node_id = node_id
        self.redis = redis_client
        self.peers = peers  # Dictionary of peer nodes: {id: {host, port}}
        self.log = logging.getLogger(f"FailureDetector-{node_id}")

        # Konfigurasi Heartbeat dan Timeout
        self.HEARTBEAT_KEY = "heartbeat:node:"
        self.HEARTBEAT_INTERVAL = 1  # Kirim heartbeat setiap 1 detik
        self.FAILURE_TIMEOUT = 3     # Anggap gagal jika tidak ada heartbeat selama 3 detik
        
        # State untuk melacak status kegagalan
        self.failed_nodes = set()

    async def start(self):
        """Memulai detektor kegagalan dengan dua loop: kirim dan cek."""
        self.log.info("Starting Failure Detector loops...")
        asyncio.create_task(self._send_heartbeats())
        asyncio.create_task(self._check_failures())
    
    # --------------------------------------------------------------------
    # 1. Heartbeat Sender
    # --------------------------------------------------------------------

    async def _send_heartbeats(self):
        """Secara periodik, perbarui timestamp di Redis."""
        key = self.HEARTBEAT_KEY + str(self.node_id)
        while True:
            current_time = int(time.time())
            # Simpan timestamp saat ini ke Redis
            await self.redis.set(key, current_time)
            
            # Set TTL (Time To Live) agar key otomatis hilang jika node benar-benar mati dan tidak mengupdate
            # Kita set 2x FAILURE_TIMEOUT untuk margin aman.
            await self.redis.expire(key, self.FAILURE_TIMEOUT * 2) 
            
            #self.log.debug(f"Heartbeat sent: {current_time}")
            await asyncio.sleep(self.HEARTBEAT_INTERVAL)

    # --------------------------------------------------------------------
    # 2. Failure Checker
    # --------------------------------------------------------------------

    async def _check_failures(self):
        """Secara periodik, periksa timestamp peers untuk mendeteksi kegagalan."""
        while True:
            current_time = int(time.time())
            
            for peer_id in self.peers.keys():
                # Jangan cek diri sendiri
                if peer_id == self.node_id:
                    continue
                
                peer_key = self.HEARTBEAT_KEY + str(peer_id)
                last_heartbeat = await self.redis.get(peer_key)
                
                if last_heartbeat is None:
                    # Key hilang atau belum pernah diset
                    if peer_id not in self.failed_nodes:
                        self._mark_failed(peer_id, "Key missing (possible crash or never started)")
                
                else:
                    last_time = int(last_heartbeat)
                    time_diff = current_time - last_time
                    
                    if time_diff > self.FAILURE_TIMEOUT:
                        if peer_id not in self.failed_nodes:
                            self._mark_failed(peer_id, f"Heartbeat expired ({time_diff}s > {self.FAILURE_TIMEOUT}s)")
                    else:
                        if peer_id in self.failed_nodes:
                            self._mark_recovered(peer_id)

            await asyncio.sleep(self.HEARTBEAT_INTERVAL)

    # --------------------------------------------------------------------
    # 3. State Management
    # --------------------------------------------------------------------

    def _mark_failed(self, peer_id, reason):
        """Menandai node sebagai gagal dan mencatatnya."""
        self.failed_nodes.add(peer_id)
        self.log.warning(f"🚨 Node {peer_id} marked as FAILED. Reason: {reason}")
        # Tambahkan logika notifikasi Raft/Queue di sini jika diperlukan

    def _mark_recovered(self, peer_id):
        """Menandai node sebagai pulih."""
        self.failed_nodes.remove(peer_id)
        self.log.info(f"✅ Node {peer_id} has RECOVERED.")

    def get_failed_nodes(self):
        """Mengembalikan set ID node yang dianggap gagal."""
        return self.failed_nodes

# Contoh penggunaan di BaseNode atau LockManagerNode:
# fd = FailureDetector(self.node_id, self.redis, self.peers)
# asyncio.create_task(fd.start())