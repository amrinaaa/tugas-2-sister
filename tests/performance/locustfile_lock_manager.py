# tests/performance/locustfile_lock_manager.py

import requests
import random
import uuid
import time
from locust import HttpUser, task, between

# --- Konfigurasi ---
# Salin konfigurasi peers dari tes integrasi
PEERS = {
    1: {'host': 'localhost', 'port': 8001},
    2: {'host': 'localhost', 'port': 8002},
    3: {'host': 'localhost', 'port': 8003},
}
# Kumpulan resource yang akan diperebutkan
RESOURCE_POOL = [f"resource_{i}" for i in range(20)]

# --- Helper untuk Menemukan Leader ---
# Locust berjalan dalam proses terpisah, jadi kita perlu 
# menemukan leader saat runtime.
def find_leader_host():
    """Mencari Leader Raft saat ini menggunakan requests."""
    for i in range(1, 4):
        peer = PEERS.get(i)
        if not peer:
            continue
        url = f"http://{peer['host']}:{peer['port']}/health"
        try:
            response = requests.get(url, timeout=0.5)
            if response.status_code == 200:
                data = response.json()
                if data.get('raft_role') == 'Leader':
                    print(f"Locust found Leader: Node {i} di {peer['host']}:{peer['port']}")
                    return f"http://{peer['host']}:{peer['port']}"
        except requests.RequestException:
            continue
            
    print("Locust FAILED to find Leader. Exiting.")
    return None

class LockManagerUser(HttpUser):
    # Waktu tunggu antar tugas (0.1 detik hingga 0.5 detik)
    wait_time = between(0.1, 0.5)
    
    def on_start(self):
        """Dipanggil saat Locust User (pengguna virtual) dimulai."""
        self.client_id = str(uuid.uuid4()) # ID unik untuk pengguna virtual ini
        
        # Temukan leader dan set host untuk klien HTTP Locust
        if not self.host:
            leader_host = find_leader_host()
            if leader_host:
                self.host = leader_host
            else:
                # Jika tidak ada leader, hentikan pengguna ini
                self.stop(True)

    @task(3) # Beri bobot 3 (lebih sering) untuk exclusive locks
    def exclusive_lock_workflow(self):
        """Simulasikan alur kerja: acquire-exclusive lalu release."""
        resource = random.choice(RESOURCE_POOL)
        
        # 1. Acquire Lock
        with self.client.post(
            "/lock/acquire",
            json={"resource": resource, "type": "exclusive", "client_id": self.client_id},
            catch_response=True, # Tangkap respons agar kita bisa mengeceknya
            name="/lock/acquire (exclusive)"
        ) as response:
            if response.status_code == 200:
                response.success()
                
                # 2. Jika berhasil, Release Lock
                self.client.post(
                    "/lock/release",
                    json={"resource": resource, "client_id": self.client_id},
                    name="/lock/release (exclusive)"
                )
            elif response.status_code == 429:
                # 429 (Resource Busy) adalah respons yang valid, bukan kegagalan
                response.success()
            else:
                response.failure(f"Failed to acquire exclusive lock: {response.status_code}")

    @task(1) # Beri bobot 1 (lebih jarang) untuk shared locks
    def shared_lock_workflow(self):
        """Simulasikan alur kerja: acquire-shared lalu release."""
        resource = random.choice(RESOURCE_POOL)
        
        # 1. Acquire Lock
        with self.client.post(
            "/lock/acquire",
            json={"resource": resource, "type": "shared", "client_id": self.client_id},
            catch_response=True,
            name="/lock/acquire (shared)"
        ) as response:
            if response.status_code == 200:
                response.success()
                
                # 2. Jika berhasil, Release Lock
                self.client.post(
                    "/lock/release",
                    json={"resource": resource, "client_id": self.client_id},
                    name="/lock/release (shared)"
                )
            elif response.status_code == 429:
                response.success()
            else:
                response.failure(f"Failed to acquire shared lock: {response.status_code}")