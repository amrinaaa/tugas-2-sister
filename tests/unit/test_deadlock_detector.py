# tests/unit/test_deadlock_detector.py

import pytest
import logging
from collections import defaultdict

# Impor kelas yang akan diuji dari kode sumber Anda
from src.nodes.lock_manager import DeadlockDetector

# Buat logger tiruan (mock logger) untuk diinjeksi ke detector
# Ini mencegah error jika detector mencoba mencatat (log) sesuatu
mock_log = logging.getLogger("TestDetector")

@pytest.fixture
def detector():
    """Fixture untuk membuat instance DeadlockDetector baru untuk setiap tes."""
    return DeadlockDetector(mock_log)

def test_no_cycle(detector):
    """Tes skenario di mana tidak ada deadlock (siklus)."""
    # Klien A menunggu B
    detector.add_wait("Client_A", "Res_1", {"Client_B"})
    # Klien C menunggu D
    detector.add_wait("Client_C", "Res_2", {"Client_D"})
    
    is_cycle, path = detector.detect_cycle()
    assert is_cycle == False
    assert path == []

def test_simple_cycle(detector):
    """Tes siklus sederhana (A -> B -> A)."""
    # A menunggu B
    detector.add_wait("Client_A", "Res_1", {"Client_B"})
    # B menunggu A
    detector.add_wait("Client_B", "Res_2", {"Client_A"})
    
    is_cycle, path = detector.detect_cycle()
    assert is_cycle == True
    # Path mungkin A -> B atau B -> A, tergantung dari mana DFS dimulai
    assert "Client_A" in path
    assert "Client_B" in path

def test_long_cycle(detector):
    """Tes siklus yang lebih panjang (A -> B -> C -> A)."""
    detector.add_wait("Client_A", "Res_1", {"Client_B"})
    detector.add_wait("Client_B", "Res_2", {"Client_C"})
    detector.add_wait("Client_C", "Res_3", {"Client_A"})
    
    is_cycle, path = detector.detect_cycle()
    assert is_cycle == True
    assert "Client_A" in path
    assert "Client_B" in path
    assert "Client_C" in path

def test_remove_client_breaks_cycle(detector):
    """Tes bahwa menghapus klien akan memutus siklus."""
    # Buat siklus
    detector.add_wait("Client_A", "Res_1", {"Client_B"})
    detector.add_wait("Client_B", "Res_2", {"Client_A"})
    
    is_cycle, _ = detector.detect_cycle()
    assert is_cycle == True
    
    # Hapus salah satu klien (misalnya A, yang menyelesaikan transaksinya)
    detector.remove_client("Client_A")
    
    is_cycle_after, path_after = detector.detect_cycle()
    assert is_cycle_after == False
    assert path_after == []

def test_select_victim_oldest_timestamp(detector):
    """Tes bahwa korban yang dipilih adalah yang menunggu paling lama."""
    
    # Simulasikan info tunggu (biasanya diisi oleh add_wait)
    # Klien B menunggu paling lama (timestamp 50)
    detector.waiting_client_info["Client_A"] = {'resource': 'Res_1', 'timestamp': 100}
    detector.waiting_client_info["Client_B"] = {'resource': 'Res_2', 'timestamp': 50}
    detector.waiting_client_info["Client_C"] = {'resource': 'Res_3', 'timestamp': 75}

    involved_clients = ["Client_A", "Client_B", "Client_C"]
    
    victim = detector.select_victim(involved_clients)
    
    assert victim == "Client_B"