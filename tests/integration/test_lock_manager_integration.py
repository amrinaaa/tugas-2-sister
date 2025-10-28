import pytest
import asyncio
import aiohttp
import json
from collections import defaultdict
import pytest_asyncio

# --- KONFIGURASI SIMULASI PEERS ---
PEERS = {
    1: {'host': 'localhost', 'port': 8001},
    2: {'host': 'localhost', 'port': 8002},
    3: {'host': 'localhost', 'port': 8003},
}
RESOURCE = "data_record_A"
LOCK_TIMEOUT = 5.0  # Timeout untuk operasi lock

# --- UTILITY FUNGSI ---
# (Fungsi helper: get_node_status, find_leader, acquire_lock, release_lock, get_wfg
#  tetap sama seperti di versi Anda sebelumnya. Tidak perlu diubah.)

async def get_node_status(node_id):
    """Mengambil status kesehatan dan Raft dari node."""
    peer = PEERS.get(node_id)
    if not peer:
        return None
    url = f"http://{peer['host']}:{peer['port']}/health"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=1.0) as response:
                if response.status == 200:
                    return await response.json()
                return None
    except Exception:
        return None

async def find_leader():
    """Mencari Leader Raft saat ini."""
    for i in range(1, 4):
        status = await get_node_status(i)
        if status and status.get('raft_role') == 'Leader':
            print(f"\n💡 Leader ditemukan: Node {i}")
            return i, status
    
    await asyncio.sleep(2.0)
    for i in range(1, 4):
        status = await get_node_status(i)
        if status and status.get('raft_role') == 'Leader':
            print(f"\n💡 Leader ditemukan setelah delay: Node {i}")
            return i, status
            
    print("\n❌ Gagal menemukan Leader.")
    return None, None

async def acquire_lock(node_id, resource, lock_type, client_id):
    """Mengirim permintaan acquire lock."""
    peer = PEERS.get(node_id)
    
    if not peer or not isinstance(node_id, int):
        return 500, {"success": False, "error": f"Invalid Node ID: {node_id}"}
        
    url = f"http://{peer['host']}:{peer['port']}/lock/acquire"
    payload = {"resource": resource, "type": lock_type, "client_id": client_id}
    
    async with aiohttp.ClientSession() as session:
        try:
            async with session.post(url, json=payload, timeout=LOCK_TIMEOUT) as response:
                data = await response.json()
                return response.status, data
        except (aiohttp.ClientConnectorError, asyncio.TimeoutError):
            return 503, {"success": False, "error": f"Connection/Timeout Error to Node {node_id}"}

async def release_lock(node_id, resource, client_id):
    """Mengirim permintaan release lock."""
    peer = PEERS.get(node_id)
    
    if not peer or not isinstance(node_id, int):
        return 500, {"success": False, "error": f"Invalid Node ID: {node_id}"}
        
    url = f"http://{peer['host']}:{peer['port']}/lock/release"
    payload = {"resource": resource, "client_id": client_id}

    async with aiohttp.ClientSession() as session:
        try:
            async with session.post(url, json=payload, timeout=LOCK_TIMEOUT) as response:
                data = await response.json()
                return response.status, data
        except (aiohttp.ClientConnectorError, asyncio.TimeoutError):
            return 503, {"success": False, "error": f"Connection/Timeout Error to Node {node_id}"}

async def get_wfg(node_id):
    """Mengambil Wait-For Graph dari Leader."""
    peer = PEERS.get(node_id)
    
    if not peer or not isinstance(node_id, int):
        return {"wait_for_graph": {}, "error": f"Invalid Node ID: {node_id}"}
        
    url = f"http://{peer['host']}:{peer['port']}/debug/wfg"
    
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=1.0) as response:
                if response.status == 200:
                    return await response.json()
                return {}
    except Exception:
        return {}

# --- FIXTURE PYTEST ---

@pytest_asyncio.fixture(scope="function")
async def raft_leader_info():
    """Fixture untuk memastikan dan mengembalikan Leader ID sebelum tes berjalan."""
    leader_id, _ = await find_leader()
    if leader_id is None:
        pytest.skip("No Raft Leader found. Ensure lock_manager nodes 1, 2, 3 are running.")
    return leader_id

# --- TEST KASUS ---
# (Semua fungsi tes di bawah ini tetap sama,
#  tetap menggunakan 'await raft_leader_info')

@pytest.mark.asyncio
async def test_01_exclusive_lock_acquisition_and_release(raft_leader_info):
    """Test skenario dasar: 1 klien ambil Exclusive, lalu rilis."""
    leader_id = raft_leader_info 
    client_id = "Client_E1"
    
    # 1. Acquire Exclusive Lock
    status, data = await acquire_lock(leader_id, RESOURCE, "exclusive", client_id)
    
    assert status == 200, f"Acquire failed with status {status}: {data}"
    assert data.get('success') == True
    print(f"\n✅ Exclusive Lock (Client {client_id}) acquired.")

    # 2. Release Exclusive Lock
    status, data = await release_lock(leader_id, RESOURCE, client_id)
    
    assert status == 200, f"Release failed with status {status}: {data}"
    assert data.get('success') == True
    print(f"✅ Exclusive Lock (Client {client_id}) released.")

@pytest.mark.asyncio
async def test_02_shared_lock_compatibility(raft_leader_info):
    """Test skenario kompatibilitas: Shared locks bisa diambil bersamaan."""
    leader_id = raft_leader_info
    client_s1 = "Client_S1"
    client_s2 = "Client_S2"

    # 1. Client 1 Acquire Shared Lock
    status, data = await acquire_lock(leader_id, RESOURCE, "shared", client_s1)
    assert status == 200 and data.get('success') == True, f"C1 Acquire failed: {data}"
    print(f"\n✅ Shared Lock (Client {client_s1}) acquired.")

    # 2. Client 2 Acquire Shared Lock
    status, data = await acquire_lock(leader_id, RESOURCE, "shared", client_s2)
    assert status == 200 and data.get('success') == True, f"C2 Acquire failed: {data}"
    print(f"✅ Shared Lock (Client {client_s2}) acquired.")

    # 3. Client 1 Release Lock
    await release_lock(leader_id, RESOURCE, client_s1)

    # 4. Client 2 Release Lock
    status, data = await release_lock(leader_id, RESOURCE, client_s2)
    assert status == 200 and data.get('success') == True, f"C2 Release failed: {data}"
    print("✅ Shared Locks released successfully.")

@pytest.mark.asyncio
async def test_03_exclusive_lock_blocking(raft_leader_info):
    """Test skenario blocking: Exclusive Lock menghalangi Shared Lock."""
    leader_id = raft_leader_info
    client_e = "Client_E_Block"
    client_s = "Client_S_Waiter"
    
    # Pastikan resource bersih dari tes sebelumnya
    await release_lock(leader_id, RESOURCE, client_e) 
    await release_lock(leader_id, RESOURCE, client_s) 
    
    # 1. Client E Acquire Exclusive Lock
    status_e, data_e = await acquire_lock(leader_id, RESOURCE, "exclusive", client_e)
    assert status_e == 200 and data_e.get('success') == True, f"C_E Acquire failed: {data_e}"
    print(f"\n✅ Exclusive Lock (Client {client_e}) acquired.")

    # 2. Client S Coba Acquire Shared Lock (Harus Gagal/Wait)
    status_s, data_s = await acquire_lock(leader_id, RESOURCE, "shared", client_s)
    
    assert status_s == 429
    assert data_s.get('success') == False
    assert "waiting" in data_s.get('error', '')
    print(f"✅ Shared Lock (Client {client_s}) blocked (Status 429/Waiting).")

    # 3. Cek Wait-For-Graph (WFG)
    wfg = await get_wfg(leader_id)
    assert client_s in wfg.get('wait_for_graph', {})
    assert client_e in wfg['wait_for_graph'].get(client_s, set())
    print(f"✅ Client {client_s} terdaftar di WFG menunggu Client {client_e}.")
    
    # 4. Client E Release Lock
    await release_lock(leader_id, RESOURCE, client_e)
    print(f"✅ Exclusive Lock (Client {client_e}) released.")

@pytest.mark.asyncio
async def test_04_deadlock_detection(raft_leader_info):
    """Test skenario deteksi Deadlock (A menunggu B, B menunggu A)."""
    leader_id = raft_leader_info
    res_A = "res_A"
    res_B = "res_B"
    client_1 = "Client_DL1"
    client_2 = "Client_DL2"
    
    # Pastikan resource bersih
    for res in [res_A, res_B]:
        await release_lock(leader_id, res, client_1)
        await release_lock(leader_id, res, client_2)

    # 1. Client 1 Acquire Exclusive Lock A
    status, _ = await acquire_lock(leader_id, res_A, "exclusive", client_1)
    assert status == 200
    
    # 2. Client 2 Acquire Exclusive Lock B
    status, _ = await acquire_lock(leader_id, res_B, "exclusive", client_2)
    assert status == 200
    print("\n✅ Initial Locks acquired: C1(A), C2(B).")

    # 3. Client 1 Coba Acquire Exclusive Lock B (Wait: C1 waits for C2)
    status_c1, data_c1 = await acquire_lock(leader_id, res_B, "exclusive", client_1)
    assert status_c1 == 429
    print(f"✅ C1 blocked on {res_B}.")

    # 4. Client 2 Coba Acquire Exclusive Lock A (Wait: C2 waits for C1 -> DEADLOCK)
    status_c2, data_c2 = await acquire_lock(leader_id, res_A, "exclusive", client_2)
    assert status_c2 == 429 
    print(f"✅ C2 blocked on {res_A} -> Deadlock should occur.")

    # 5. Tunggu Deadlock Detection Loop berjalan (5 detik + margin)
    await asyncio.sleep(6.0) 
    
    # 6. Cek Lock State (simulasi: coba ambil lock korban)
    status_check_a, data_check_a = await acquire_lock(leader_id, res_A, "exclusive", "Checker")
    status_check_b, data_check_b = await acquire_lock(leader_id, res_B, "exclusive", "Checker")

    # Setidaknya salah satu harus sukses (korban telah melepaskan locknya)
    if status_check_a == 200:
        print(f"✅ Deadlock resolved: Lock {res_A} (milik C1) berhasil diambil. C1 adalah korban.")
    elif status_check_b == 200:
        print(f"✅ Deadlock resolved: Lock {res_B} (milik C2) berhasil diambil. C2 adalah korban.")
    else:
        print("❌ Deadlock detection/resolution failed to release the victim's lock within the timeout.")
        wfg_debug = await get_wfg(leader_id)
        assert False, f"Deadlock resolution did not successfully release a lock. WFG: {wfg_debug.get('wait_for_graph')}"
    
    # Cleanup: Release lock "Checker"
    await release_lock(leader_id, res_A, "Checker")
    await release_lock(leader_id, res_B, "Checker")
    
    # Cleanup: Pastikan Waiters dikeluarkan dari WFG
    wfg_final = await get_wfg(leader_id)
    assert client_1 not in wfg_final.get('wait_for_graph', {})
    assert client_2 not in wfg_final.get('wait_for_graph', {})
    print("✅ WFG dibersihkan setelah resolusi deadlock.")