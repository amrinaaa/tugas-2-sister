# File: src/nodes/lock_manager.py (Sudah diperbaiki dengan Swagger)

from aiohttp import web
from src.nodes.base_node import BaseNode
from src.consensus.raft import RaftNode
import asyncio
import logging
import uuid
from collections import defaultdict
import random
from aiohttp_swagger3 import SwaggerDocs, SwaggerUiSettings

# --- Deadlock Detector Class ---
class DeadlockDetector:
    def __init__(self, log):
        self.log = log
        self.wait_for_graph = defaultdict(set)
        self.waiting_client_info = {}

    def add_wait(self, waiting_client_id, resource, holding_client_ids):
        self.wait_for_graph[waiting_client_id].update(holding_client_ids)
        self.waiting_client_info[waiting_client_id] = {
            'resource': resource,
            'timestamp': asyncio.get_event_loop().time()
        }
        self.log.debug(f"WFG: {waiting_client_id} waits for {holding_client_ids}")

    def remove_client(self, client_id):
        if client_id in self.wait_for_graph:
            del self.wait_for_graph[client_id]
        if client_id in self.waiting_client_info:
            del self.waiting_client_info[client_id]
        for waiter in list(self.wait_for_graph.keys()):
            if client_id in self.wait_for_graph[waiter]:
                self.wait_for_graph[waiter].remove(client_id)
                if not self.wait_for_graph[waiter]:
                    del self.wait_for_graph[waiter]

    def detect_cycle(self):
        visited = set()
        recursion_stack = set()
        for client in list(self.wait_for_graph.keys()):
            if client not in visited:
                is_cycle, cycle_path = self._dfs_util(client, visited, recursion_stack)
                if is_cycle:
                    return True, cycle_path
        return False, []

    def _dfs_util(self, current_client, visited, recursion_stack):
        visited.add(current_client)
        recursion_stack.add(current_client)
        
        for neighbor in self.wait_for_graph.get(current_client, set()):
            if neighbor in recursion_stack:
                return True, list(recursion_stack)
            if neighbor not in visited:
                is_cycle, cycle_path = self._dfs_util(neighbor, visited, recursion_stack)
                if is_cycle:
                    return True, cycle_path
                    
        recursion_stack.remove(current_client)
        return False, []

    def select_victim(self, involved_clients):
        if not involved_clients:
            return None
        victim = min(
            involved_clients,
            key=lambda c: self.waiting_client_info.get(c, {}).get('timestamp', 0)
        )
        return victim

# --- Lock Manager Node ---
class LockManagerNode(BaseNode):
    def __init__(self):
        super().__init__('lock_manager')
        
        self.raft = RaftNode(self)
        self.locks = defaultdict(lambda: {'exclusive_owner': None, 'shared_holders': set()})
        self.deadlock_detector = DeadlockDetector(self.log)
        
        self.setup_custom_routes() # Ini akan mendaftarkan rute internal Raft
        asyncio.create_task(self.run_deadlock_detection())
        
        # --- PERBAIKAN: Panggil setup_swagger ---
        self.setup_swagger()
        
    def setup_swagger(self):
        """Mengkonfigurasi dan mendaftarkan rute API publik ke Swagger."""
        swagger = SwaggerDocs(
            self.app,
            swagger_ui_settings=SwaggerUiSettings(path="/swagger/"), # URL untuk UI
            title="Distributed Lock Manager API",
            version="1.0.0",
            description="API untuk mengelola lock terdistribusi menggunakan Raft"
        )
        # Daftarkan rute yang ingin Anda dokumentasikan
        swagger.add_routes([
            # Rute API utama
            web.post('/lock/acquire', self.acquire_lock_handler),
            web.post('/lock/release', self.release_lock_handler),
            web.get('/debug/wfg', self.debug_wfg_handler),
            
            # Daftarkan ulang rute dari BaseNode agar muncul di Swagger
            web.get('/health', self.health_check),
            web.get('/failed_peers', self.failed_peers_check),
        ])

    def setup_custom_routes(self):
        # --- PERBAIKAN: Pisahkan rute internal dan publik ---
        # Rute-rute ini adalah untuk komunikasi internal cluster (Raft)
        # dan tidak perlu didokumentasikan di Swagger publik.
        # Rute API publik dipindahkan ke setup_swagger().
        self.app.add_routes([
            web.post('/raft/request_vote', self.request_vote_handler),
            web.post('/raft/append_entries', self.append_entries_handler),
        ])

    async def run_loop(self):
        await self.raft.run_loop()

    # --- Raft RPC Handlers ---
    # (Tidak perlu docstring Swagger untuk rute internal)
    async def request_vote_handler(self, request):
        payload = await request.json()
        
        response = await self.raft.handle_request_vote(
            payload.get('term'), 
            payload.get('candidate_id'), 
            payload.get('last_log_index'), 
            payload.get('last_log_term')
        )
        
        response['success'] = response.get('vote_granted', False)
        
        self.log.info(f"Received RequestVote: {payload}. Response: {response}")
        return web.json_response(response)


    async def append_entries_handler(self, request):
        payload = await request.json()
        
        response = await self.raft.handle_append_entries(
            payload.get('term'), 
            payload.get('leader_id'), 
            payload.get('entries'),
            payload.get('leader_commit'),
            payload.get('prev_log_index', 0),
            payload.get('prev_log_term', 0)
        )
        
        self.election_timer_event.set()
        
        self.log.info(f"Received AppendEntries (Heartbeat): {payload}. Response: {response}")
        return web.json_response(response)

    # --- State Machine Command Application (Menerapkan Lock/Unlock) ---
    async def apply_command(self, command_str):
        """Menerapkan perintah yang dikomit Raft ke State Machine Lock Manager."""
        self.log.info(f"SM: Applying committed command: {command_str}")
        
        parts = command_str.split(':')
        operation = parts[0]
        resource = parts[1]
        
        if operation == 'LOCK' and len(parts) == 4:
            lock_type = parts[2]
            client_id = parts[3]
            state = self.locks[resource]
            
            # Logika Lock
            if lock_type == 'exclusive':
                state['exclusive_owner'] = client_id
                state['shared_holders'].clear()
            elif lock_type == 'shared':
                if not state['exclusive_owner']:
                    state['shared_holders'].add(client_id)
            
            self.log.info(f"SM: Lock granted on {resource} ({lock_type}) to {client_id}")

        elif operation == 'UNLOCK' and len(parts) >= 3:
            # Perbaikan dari tes sebelumnya: sesuaikan parsing client_id
            client_id = parts[3] if len(parts) == 4 else parts[2]
            state = self.locks.get(resource)
            
            if state:
                if state['exclusive_owner'] == client_id:
                    state['exclusive_owner'] = None
                elif client_id in state['shared_holders']:
                    state['shared_holders'].remove(client_id)
                    
                # Bersihkan state jika resource bebas
                if not state['exclusive_owner'] and not state['shared_holders']:
                    del self.locks[resource]
                    
            self.log.info(f"SM: Lock released on {resource} by {client_id}")
        
        # CRITICAL FIX: Implement forced lock release for the victim
        elif operation == 'DEADLOCK_RESOLVE' and len(parts) == 4:
            victim_id = parts[3]
            self.log.warning(f"SM: ABORTING transaction and releasing locks for victim {victim_id}")
            
            resources_to_clean = []
            
            for res in list(self.locks.keys()): 
                state = self.locks[res]
                
                if state['exclusive_owner'] == victim_id:
                    state['exclusive_owner'] = None
                    resources_to_clean.append(res)
                
                if victim_id in state['shared_holders']:
                    state['shared_holders'].remove(victim_id)
                    resources_to_clean.append(res)
            
            for res in set(resources_to_clean):
                state = self.locks.get(res)
                if state and not state['exclusive_owner'] and not state['shared_holders']:
                    del self.locks[res]

            self.log.info(f"SM: All locks released for victim {victim_id} due to Deadlock Resolution.")

    # --- Debug Handler ---
    async def debug_wfg_handler(self, request):
        """
        ---
        summary: Tampilkan Wait-For-Graph (WFG)
        description: (Hanya Debug) Mengembalikan WFG saat ini dari Leader.
        tags:
          - DebugAPI
        responses:
          "200":
            description: Representasi JSON dari WFG.
            content:
              application/json:
                schema:
                  type: object
                  example: {"wait_for_graph": {"Client_A": ["Client_B"]}}
        """
        wfg_copy = {k: list(v) for k, v in self.deadlock_detector.wait_for_graph.items()}
        return web.json_response({"wait_for_graph": wfg_copy})

    # --- Lock Handlers (Raft Integration: Sinkron) ---
    async def acquire_lock_handler(self, request):
        """
        ---
        summary: Memperoleh Lock Terdistribusi
        description: Mencoba memperoleh lock (exclusive atau shared) pada suatu resource.
        tags:
          - LockAPI
        requestBody:
          required: true
          content:
            application/json:
              schema:
                type: object
                properties:
                  resource:
                    type: string
                    example: "data_record_A"
                  type:
                    type: string
                    enum: [exclusive, shared]
                    example: "exclusive"
                  client_id:
                    type: string
                    example: "client-uuid-12345"
        responses:
          "200":
            description: Lock berhasil diperoleh dan dikomit.
          "429":
            description: Resource sibuk (lock dipegang oleh klien lain).
          "307":
            description: Redirect ke Node Leader Raft.
          "500":
            description: Kegagalan replikasi Raft.
        """
        if self.raft.role != 'Leader':
            return web.json_response(
                {"success": False, "error": "Not Leader", "leader_id": self.raft.leader_id},
                status=307
            )

        data = await request.json()
        resource = data.get('resource')
        lock_type = data.get('type')
        client_id = data.get('client_id', str(uuid.uuid4()))

        # Cek kompatibilitas di Leader sebelum replikasi
        can_grant = await self._check_lock_compatibility(resource, lock_type, client_id)
        command = f"LOCK:{resource}:{lock_type}:{client_id}"

        if can_grant:
            # Memanggil replicate_command, yang akan memblokir hingga log dikomit oleh kuorum
            success, msg = await self.raft.replicate_command(command)
            
            if success:
                # Perbaikan dari tes sebelumnya: Hapus sleep/waiter yang tidak perlu
                self.deadlock_detector.remove_client(client_id)
                self.metrics.increment('lock_grants')
                return web.json_response({"success": True, "message": "Lock acquired and committed.", "client_id": client_id})
            else:
                return web.json_response({"success": False, "error": f"Raft replication failed: {msg}"}, status=500)
        else:
            # Jika tidak bisa langsung diberikan, masukkan ke detektor deadlock
            holders = await self._get_current_holders(resource)
            self.deadlock_detector.add_wait(client_id, resource, holders)
            self.metrics.increment('lock_requests')
            return web.json_response({"success": False, "error": f"Resource busy. Client {client_id} waiting."}, status=429)

    async def release_lock_handler(self, request):
        """
        ---
        summary: Melepaskan Lock Terdistribusi
        description: Melepaskan lock yang sebelumnya dipegang oleh klien.
        tags:
          - LockAPI
        requestBody:
          required: true
          content:
            application/json:
              schema:
                type: object
                properties:
                  resource:
                    type: string
                    example: "data_record_A"
                  client_id:
                    type: string
                    example: "client-uuid-12345"
        responses:
          "200":
            description: Lock berhasil dilepas dan dikomit.
          "307":
            description: Redirect ke Node Leader Raft.
        """
        if self.raft.role != 'Leader':
            return web.json_response({"success": False, "error": "Not Leader", "leader_id": self.raft.leader_id}, status=307)
        
        data = await request.json()
        resource = data.get('resource')
        lock_type = data.get('type', 'unknown') # Tipe tidak terlalu penting untuk rilis
        client_id = data.get('client_id') # Ambil client_id (dari tes sebelumnya)
        
        command = f"UNLOCK:{resource}:{lock_type}:{client_id}"
        success, msg = await self.raft.replicate_command(command)

        if success:
            # Perbaikan dari tes sebelumnya: Hapus sleep
            return web.json_response({"success": True, "message": "Lock released and committed."})
        else:
            return web.json_response({"success": False, "error": f"Raft replication failed: {msg}"}, status=500)

    # --- Lock Utility Methods (Tetap) ---
    async def _get_current_holders(self, resource):
        state = self.locks.get(resource)
        if not state: return set()
        holders = set()
        if state['exclusive_owner']: holders.add(state['exclusive_owner'])
        holders.update(state['shared_holders'])
        return holders

    async def _check_lock_compatibility(self, resource, lock_type, client_id):
        state = self.locks.get(resource)
        if not state: return True
        
        if lock_type == 'exclusive':
            if state['exclusive_owner'] and state['exclusive_owner'] != client_id:
                return False
            if state['shared_holders']:
                return False
            return True
        
        elif lock_type == 'shared':
            if state['exclusive_owner']:
                return state['exclusive_owner'] == client_id
            return True
        
        return False

    # --- Deadlock Detection Loop (Tetap) ---
    async def run_deadlock_detection(self):
        while True:
            await asyncio.sleep(5)
            if self.raft.role == 'Leader':
                is_deadlock, involved_clients = self.deadlock_detector.detect_cycle()
                if is_deadlock:
                    victim_id = self.deadlock_detector.select_victim(involved_clients)
                    victim_resource = self.waiting_client_info.get(victim_id, {}).get('resource', 'UNKNOWN')
                    resolve_command = f"DEADLOCK_RESOLVE:{victim_resource}:ABORT:{victim_id}"
                    
                    success, msg = await self.raft.replicate_command(resolve_command)
                    
                    if success:
                        self.deadlock_detector.remove_client(victim_id)
                        self.log.info(f"Deadlock resolution command sent and committed for client {victim_id}.")