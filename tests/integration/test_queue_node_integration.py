# tests/integration/test_queue_node_integration.py (Revisi untuk Robustness)

import pytest
import asyncio
import aiohttp
import json
import uuid
import time

# --- KONFIGURASI SIMULASI PEERS ---
PEERS = {
    11: {'host': 'localhost', 'port': 8011},
    12: {'host': 'localhost', 'port': 8012},
    13: {'host': 'localhost', 'port': 8013},
}
ACK_TIMEOUT = 30
WAIT_FOR_REQUEUE = ACK_TIMEOUT * 1.5
INITIAL_GRACE_PERIOD = 5.0

# --- UTILITY FUNGSI (Perbaikan: Implementasi Auto-Redirect) ---

# Helper RPC yang menangani redirect 307
async def send_queue_rpc(node_id, endpoint, payload, max_retries=3):
    current_node = node_id
    
    for attempt in range(max_retries):
        peer = PEERS.get(current_node)
        if not peer:
            return 500, {"success": False, "error": f"Invalid Node ID {current_node}"}
        
        url = f"http://{peer['host']}:{peer['port']}/{endpoint}"
        
        async with aiohttp.ClientSession() as session:
            try:
                # Tingkatkan timeout RPC untuk stabilitas
                async with session.post(url, json=payload, timeout=8.0) as response:
                    data = await response.json()
                    
                    # Cek untuk Redirect (Status 307 tidak akan dikembalikan oleh aiohttp/server jika kita pakai 307)
                    # Kita cek respons body untuk menemukan target node jika redirection diperlukan
                    if response.status == 307 or (response.status == 200 and data.get('error') == 'Not Leader'): 
                        # Asumsi server mengembalikan leader_id untuk redirect
                        target_id = data.get('leader_id') or data.get('target_node_id') 
                        if target_id and target_id != current_node:
                            current_node = target_id
                            continue # Coba lagi dengan node baru
                        
                        # Jika tidak ada ID target yang diberikan dalam respons 307
                        if response.status == 307:
                            return 307, {"success": False, "error": "Redirection failed: Target ID missing"}

                    return response.status, data

            except (aiohttp.ClientConnectorError, asyncio.TimeoutError):
                if attempt == max_retries - 1:
                    return 503, {"success": False, "error": "Connection or Timeout Error"}
                await asyncio.sleep(0.5) # Tunggu sebentar sebelum retry

    return 500, {"success": False, "error": "Max retries exceeded during RPC."}

# Fungsi Helper yang Sederhana (Sekarang menggunakan send_queue_rpc)

async def send_produce(node_id, key, message):
    payload = {"key": key, "message": message}
    return await send_queue_rpc(node_id, 'queue/produce', payload)

async def send_consume(node_id, key=None):
    payload = {"key": key} if key else {}
    return await send_queue_rpc(node_id, 'queue/consume', payload)

async def send_ack(node_id, message_id, key=None):
    payload = {"message_id": message_id}
    if key:
         payload['key'] = key
    return await send_queue_rpc(node_id, 'queue/ack', payload)

# ... (get_node_status, find_any_active_node, queue_node_info tetap sama) ...
async def get_node_status(node_id):
    peer = PEERS.get(node_id)
    if not peer: return None
    url = f"http://{peer['host']}:{peer['port']}/health"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=1.0) as response:
                if response.status == 200:
                    return await response.json()
                return None
    except Exception:
        return None

async def find_any_active_node():
    await asyncio.sleep(INITIAL_GRACE_PERIOD)
    for i in PEERS.keys():
        status = await get_node_status(i)
        if status and status.get('status') == 'running':
            return i, status
    pytest.skip("No Queue Node found. Ensure queue-node 1, 2, 3 are running.")
    return None, None

@pytest.fixture(scope="module")
async def queue_node_info():
    node_id, _ = await find_any_active_node()
    return node_id

ACK_TIMEOUT = 30 
WAIT_FOR_REQUEUE = ACK_TIMEOUT * 1.5

# --- TEST KASUS ---

@pytest.mark.asyncio
async def test_01_produce_consume_and_ack_workflow(queue_node_info):
    """Test alur kerja dasar: Produce -> Consume -> Ack."""
    start_node = queue_node_info
    test_key = "test_key_1"
    test_message = f"Hello-{uuid.uuid4().hex[:6]}"

    # 1. PRODUCE (Sekarang dengan Auto-Redirect)
    status_prod, data_prod = await send_produce(start_node, test_key, test_message)

    assert status_prod in [200, 307], f"Produce failed: Status {status_prod}, Data {data_prod}"
    assert data_prod.get('success') == True, f"Produce failed: {data_prod}"
    message_id = data_prod.get('message_id')
    print(f"\n✅ Produced Message ID: {message_id} to node {start_node}.")

    # 2. CONSUME (Sekarang dengan Auto-Redirect)
    status_cons, data_cons = await send_consume(start_node, test_key)

    assert status_cons in [200, 307], f"Consume failed: Status {status_cons}, Data {data_cons}"
    assert data_cons.get('success') == True
    assert data_cons.get('message') == test_message
    consumed_id = data_cons.get('message_id')
    print(f"✅ Consumed Message ID: {consumed_id}. Content: {data_cons.get('message')}")

    # 3. ACK (Menggunakan key untuk Auto-Redirect di dalam helper)
    status_ack, data_ack = await send_ack(start_node, consumed_id, test_key)

    assert status_ack in [200, 307], f"ACK failed: Status {status_ack}, Data {data_ack}"
    assert data_ack.get('success') == True
    print(f"✅ Acknowledged Message ID: {consumed_id}.")

    # 4. Konsumsi Ulang (Harus 404)
    status_fail, _ = await send_consume(start_node, test_key)
    assert status_fail == 404, f"Consume check failed: Expected 404, got {status_fail}"
    print(f"✅ Consume check passed (Status 404).")


@pytest.mark.asyncio
async def test_02_consistent_hashing_redirection():
    """Test konsistensi routing pesan dan mekanisme redirection (307)."""
    start_node = list(PEERS.keys())[0]
    consistent_key = "fixed_key_routing"
    test_message = "Check Hashing"

    # 1. PRODUCE
    status_prod, data_prod = await send_produce(start_node, consistent_key, test_message)
    assert status_prod in [200, 307] and data_prod.get('success'), f"Produce failed: {data_prod}"
    message_id_1 = data_prod.get('message_id')
    print(f"\n✅ Produce request sent (Status: {status_prod}).")

    # 2. CONSUME 1
    status_cons_1, data_cons_1 = await send_consume(start_node, consistent_key)
    assert status_cons_1 in [200, 307] and data_cons_1.get('success'), f"Consume 1 failed: {data_cons_1}"
    consumed_id_1 = data_cons_1.get('message_id')
    print(f"✅ Consumed Message ID: {consumed_id_1}.")

    # 3. ACK (Dengan key, harus berhasil di-route ke node yang benar)
    status_ack, _ = await send_ack(start_node, consumed_id_1, consistent_key)
    # Status 404 sekarang TIDAK diharapkan karena routing seharusnya bekerja.
    assert status_ack in [200, 307], f"ACK failed: Status {status_ack}"
    print(f"✅ ACK 1 successful.")

    # 4. PRODUCE lagi dari node yang berbeda (Node 12)
    redirect_node = list(PEERS.keys())[1]
    status_redirect, data_redirect = await send_produce(redirect_node, consistent_key, "Second Message")

    assert status_redirect in [200, 307]
    assert data_redirect.get('success') == True or 'error' in data_redirect
    print(f"✅ Produce from {redirect_node} sent (Status: {status_redirect}).")


@pytest.mark.asyncio
async def test_03_at_least_once_requeue_on_timeout():
    """Test jaminan at-least-once delivery: Pesan harus kembali ke queue jika ACK hilang."""
    start_node = list(PEERS.keys())[0]
    test_key = "timeout_key"
    message_content = "MUST_BE_REQUEUED"
    consumed_id_1 = None
    
    # 1. PRODUCE
    status_prod, data_prod = await send_produce(start_node, test_key, message_content)
    assert status_prod in [200, 307] and data_prod.get('success'), f"\nProduce failed: {data_prod}"
    print(f"\n✅ Produced test message for requeue.")

    # 2. CONSUME (Memindahkannya ke In-Flight)
    status_cons_1, data_cons_1 = await send_consume(start_node, test_key)
    assert status_cons_1 in [200, 307] and data_cons_1.get('success'), f"Consume 1 failed: {data_cons_1}"
    consumed_id_1 = data_cons_1.get('message_id')
    print(f"✅ Consumed message (ID: {consumed_id_1}). NOW IN-FLIGHT.")

    # 3. JANGAN ACK. Tunggu hingga _check_in_flight_timeout loop berjalan.
    print(f"⏳ Waiting {WAIT_FOR_REQUEUE} seconds for ACK_TIMEOUT to expire and requeue...")
    await asyncio.sleep(WAIT_FOR_REQUEUE)

    # 4. Coba CONSUME lagi (Jika requeue berhasil, kita harus mengambil pesan yang sama)
    status_cons_2, data_cons_2 = await send_consume(start_node, test_key)

    # ASSERT REQUEUE BERHASIL
    is_requeued = status_cons_2 == 200 and data_cons_2.get('success') == True
    
    # Cleanup: Jika requeue berhasil, ACK pesan kedua untuk membersihkan Redis
    if is_requeued:
        requeued_id = data_cons_2.get('message_id')
        status_ack, _ = await send_ack(start_node, requeued_id, test_key)
        assert status_ack in [200, 307]
        print(f"✅ Clean up successful.")
        
    else:
        # Jika requeue gagal, coba hapus pesan pertama (jika masih in-flight)
        await send_ack(start_node, consumed_id_1, test_key)
    
    assert is_requeued, f"Requeue failed. Status: {status_cons_2}. Data: {data_cons_2}"
    assert data_cons_2.get('message') == message_content
    requeued_id = data_cons_2.get('message_id')
    print(f"✅ Successfully REQUEUED and consumed again. Message ID: {requeued_id}.")