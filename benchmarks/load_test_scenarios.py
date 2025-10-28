# File: load_test_scenarios.py (Perbaikan Final Endpoint dan Response Logic)
from locust import HttpUser, task, between, SequentialTaskSet
import random
import uuid
import json 

# --- CONFIGURATION ---
LOCK_MANAGER_HOST = "http://lock-node-1:8001" 
QUEUE_NODE_HOST = "http://queue-node-1:8011" 
CACHE_NODE_HOST = "http://cache-node-1:8021" 

RESOURCE_POOL = [f"res_{i}" for i in range(100)] 
MESSAGE_KEYS = [f"key_{i}" for i in range(50)] 

# --- 1. Distributed Lock Manager Scenarios ---

class LockUserTasks(SequentialTaskSet):
    
    def on_start(self):
        self.client_id = str(uuid.uuid4())
        self.locked_resource = None

    def _handle_lock_response(self, response, name):
        """Helper untuk menangani response 200, 307, dan 429 sebagai SUCCESS."""
        if response.status_code == 200 and response.json().get("success"):
            response.success()
            # Hanya set locked_resource jika ini adalah ACQUIRE
            if "acquire" in name:
                self.locked_resource = response.request.json().get("resource")
        elif response.status_code == 307:
            # Redirect ke Leader baru (Raft) - Dianggap SUCCESS
            response.success() 
        elif response.status_code == 429:
            # Resource busy/Waiting (Deadlock Detection/Antrian) - Dianggap SUCCESS
            response.success()
        else:
            response.failure(f"{name} failed (Status: {response.status_code}): {response.text}")


    @task(1)
    def acquire_exclusive_lock(self):
        if self.locked_resource:
            return

        resource = random.choice(RESOURCE_POOL)
        
        # ENDPOINT FIXED: /lock/acquire
        with self.client.post("/lock/acquire", json={
            "resource": resource, 
            "type": "exclusive", 
            "client_id": self.client_id
        }, catch_response=True, name="/lock/acquire/exclusive") as response:
            self._handle_lock_response(response, "/lock/acquire/exclusive")
                
    @task(5)
    def acquire_shared_lock(self):
        resource = random.choice(RESOURCE_POOL)
        # ENDPOINT FIXED: /lock/acquire
        with self.client.post("/lock/acquire", json={
            "resource": resource, 
            "type": "shared", 
            "client_id": self.client_id
        }, catch_response=True, name="/lock/acquire/shared") as response:
             self._handle_lock_response(response, "/lock/acquire/shared")


    @task(1)
    def release_lock(self):
        if self.locked_resource:
            # ENDPOINT FIXED: /lock/release
            self.client.post("/lock/release", json={
                "resource": self.locked_resource, 
                "client_id": self.client_id
            }, name="/lock/release")
            self.locked_resource = None


class DistributedLockUser(HttpUser):
    wait_time = between(0.5, 2.5)
    host = LOCK_MANAGER_HOST
    tasks = [LockUserTasks]

# --- 2. Distributed Queue System Scenarios (Consistent Hashing) ---

class QueueUserTasks(SequentialTaskSet):
    
    def on_start(self):
        self.message_to_ack = None
        self.key = random.choice(MESSAGE_KEYS) 

    def _handle_queue_response(self, response, name):
        if response.status_code == 200 and response.json().get("success"):
            response.success()
        elif response.status_code == 307:
            response.success() # Redirect Consistent Hashing - SUCCESS
        elif response.status_code == 404:
            response.success() # Antrian kosong/ACK tidak ditemukan - SUCCESS
        else:
            response.failure(f"{name} failed (Status {response.status_code}): {response.text}")


    @task(3)
    def producer_task(self):
        key = self.key 
        with self.client.post("/queue/produce", json={
            "key": key,
            "message": f"Test message from user at {random.random()}"
        }, catch_response=True, name="/queue/produce") as response:
            self._handle_queue_response(response, "/queue/produce")


    @task(1)
    def consumer_task(self):
        key = self.key
        with self.client.post("/queue/consume", json={"key": key}, name="/queue/consume", catch_response=True) as response:
            self._handle_queue_response(response, "/queue/consume")
            if response.status_code == 200 and response.json().get("success"):
                self.message_to_ack = response.json().get("message_id")
            elif response.status_code == 404:
                self.message_to_ack = None # Antrian kosong, reset ack target

    @task(1)
    def acknowledge_task(self):
        if self.message_to_ack:
            key = self.key
            self.client.post("/queue/ack", json={
                "message_id": self.message_to_ack,
                "key": key 
            }, name="/queue/ack")
            self.message_to_ack = None


class DistributedQueueUser(HttpUser):
    wait_time = between(0.1, 1.0) 
    host = QUEUE_NODE_HOST
    tasks = [QueueUserTasks]

# --- 3. Distributed Cache Coherence Scenarios (MESI/LRU) ---

class CacheUserTasks(SequentialTaskSet):
    
    def _handle_cache_response(self, response, name):
        if response.status_code == 200:
            response.success()
        elif response.status_code == 404:
            # Data belum ada di Directory / Memory (normal untuk inisialisasi)
            response.success() 
        else:
            response.failure(f"{name} failed (Status {response.status_code}): {response.text}")


    @task(5)
    def read_cache(self):
        key = random.choice(RESOURCE_POOL)
        with self.client.post("/cache/read", json={"key": key}, catch_response=True, name="/cache/read") as response:
            self._handle_cache_response(response, "/cache/read")

    @task(1)
    def write_cache(self):
        key = random.choice(RESOURCE_POOL)
        new_value = f"New value {random.randint(100, 999)}"
        # Cache Write harusnya mengembalikan 200 (karena 404 tidak mungkin terjadi pada write)
        self.client.post("/cache/write", json={"key": key, "value": new_value}, name="/cache/write")


class DistributedCacheUser(HttpUser):
    wait_time = between(0.5, 1.5)
    host = CACHE_NODE_HOST
    tasks = [CacheUserTasks]