# File: src/consensus/raft.py (Dengan Perbaikan Logika Penerapan)

import random
import asyncio
import time
from src.utils.config import Config
from src.communication.message_passing import RPC
import math 
from collections import defaultdict 

class RaftNode:
    def __init__(self, base_node):
        self.base = base_node
        self.peers = Config.get_raft_peers()
        self.role = 'Follower'
        self.current_term = 0
        self.voted_for = None
        self.log = [] 
        self.commit_index = 0
        self.last_applied = 0 # Tetap 0
        
        # State Leader Volatil
        self.next_index = {pid: 1 for pid in self.peers if pid != self.base.node_id}
        self.match_index = {pid: 0 for pid in self.peers if pid != self.base.node_id}

        self.leader_id = None
        self.election_timeout = self._get_new_election_timeout()
        self.timer_task = None
        
        self.base.log.info(f"RaftNode initialized (ID: {self.base.node_id}). Peers: {self.peers.keys()}")

    def _get_new_election_timeout(self):
        """Menghasilkan waktu tunggu acak untuk mencegah split vote."""
        return random.randint(Config.ELECTION_TIMEOUT_MIN, Config.ELECTION_TIMEOUT_MAX) / 1000

    def _initialize_leader_state(self):
        """Dipanggil saat node memenangkan pemilihan."""
        self.base.log.info("Transition to Leader: Initializing Leader state.")
        self.leader_id = self.base.node_id
        last_log_index = len(self.log)
        
        self.next_index = {pid: last_log_index + 1 for pid in self.peers if pid != self.base.node_id}
        self.match_index = {pid: 0 for pid in self.peers if pid != self.base.node_id}
        self.base.metrics.increment('raft_leader_changes')

    def _is_log_up_to_date(self, candidate_last_log_index, candidate_last_log_term):
        """Menentukan apakah log kandidat setidaknya sama up-to-date-nya."""
        last_log_index = len(self.log)
        last_log_term = self.log[-1]['term'] if self.log else 0

        if candidate_last_log_term != last_log_term:
            return candidate_last_log_term >= last_log_term
        
        return candidate_last_log_index >= last_log_index

    async def run_loop(self):
        """Main loop Raft."""
        while True:
            if self.role == 'Follower':
                await self._follower_loop()
            elif self.role == 'Candidate':
                await self._candidate_loop()
            elif self.role == 'Leader':
                await self._leader_loop()
    
    # --- Role-Specific Loops ---

    async def _follower_loop(self):
        """Loop untuk Follower: menunggu heartbeat atau memulai pemilihan."""
        try:
            await asyncio.wait_for(self.base.election_timer_event.wait(), timeout=self.election_timeout)
            self.base.election_timer_event.clear()
        except asyncio.TimeoutError:
            self.base.log.warning(f"Election timeout! Term {self.current_term}. Becoming Candidate.")
            self.role = 'Candidate'
            self.election_timeout = self._get_new_election_timeout() 

    async def _candidate_loop(self):
        """Loop untuk Candidate: meminta suara."""
        self.current_term += 1
        self.voted_for = self.base.node_id
        votes_received = 1
        
        payload = {
            'term': self.current_term,
            'candidate_id': self.base.node_id,
            'last_log_index': len(self.log),
            'last_log_term': self.log[-1]['term'] if self.log else 0
        }
        
        self.base.log.info(f"Starting election in Term {self.current_term}. Requesting votes.")
        responses = await RPC.broadcast(self.peers, 'raft/request_vote', payload, exclude_id=self.base.node_id)
        
        for res in responses:
            peer_term = res.get('term', 0)
            if peer_term > self.current_term:
                self.base.log.warning(f"Found higher Term {peer_term} from peer. Stepping down.")
                self.current_term = peer_term
                self.role = 'Follower'
                self.voted_for = None
                return
            if res.get('vote_granted'): 
                votes_received += 1
        
        required_votes = math.floor(len(self.peers) / 2) + 1
        if votes_received >= required_votes:
            self.base.log.critical(f"Elected as Leader in Term {self.current_term}! 🎉")
            self.role = 'Leader'
            self._initialize_leader_state()
            # Tidak perlu await self._leader_loop() di sini, loop utama akan menanganinya
        else:
            self.base.log.info(f"Election failed. Received {votes_received} votes. Required: {required_votes}. Retrying.")
            await asyncio.sleep(self._get_new_election_timeout())

    # --- LEADER LOOP (Log Replication dan Komitmen) ---
    async def _leader_loop(self):
        """Loop untuk Leader: mengirim AppendEntries (Heartbeat/Replikasi) dan menghitung komitmen."""
        tasks = []
        peer_ids = [pid for pid in self.peers if pid != self.base.node_id]
        
        # Inisialisasi new_match_index_candidates dengan matchIndex Leader sendiri (yaitu, panjang log-nya)
        new_match_index_candidates = [len(self.log)] 

        for pid in peer_ids:
            next_i = self.next_index.get(pid, 1)
            prev_log_index = next_i - 1
            prev_log_term = self.log[prev_log_index - 1]['term'] if prev_log_index > 0 else 0
            
            # Kirim semua entri dari prev_log_index (yaitu, next_i - 1)
            entries_to_send = self.log[prev_log_index:] 
            
            payload = {
                'term': self.current_term, 
                'leader_id': self.base.node_id, 
                'prev_log_index': prev_log_index, 
                'prev_log_term': prev_log_term,
                'entries': entries_to_send,
                'leader_commit': self.commit_index
            }
            task = asyncio.create_task(
                RPC.send(self.peers[pid]['host'], self.peers[pid]['port'], 'raft/append_entries', payload)
            )
            tasks.append((pid, task, prev_log_index, len(entries_to_send)))
        
        responses = await asyncio.gather(*[t[1] for t in tasks], return_exceptions=True)
        required_votes = math.floor(len(self.peers) / 2) + 1
        
        for i, res in enumerate(responses):
            pid, _, sent_prev_log_index, sent_entries_count = tasks[i]
            
            if isinstance(res, dict) and 'success' in res:
                if res['success']:
                    # Berhasil: Update nextIndex dan matchIndex
                    new_match_index = sent_prev_log_index + sent_entries_count
                    
                    self.match_index[pid] = new_match_index
                    self.next_index[pid] = new_match_index + 1
                    new_match_index_candidates.append(new_match_index)
                else:
                    # Gagal (Log mismatch): Dekremen nextIndex untuk retry
                    self.base.log.warning(f"Replication failed to {pid}. Decrementing nextIndex from {self.next_index[pid]}")
                    self.next_index[pid] = max(1, self.next_index[pid] - 1)
                    # Tambahkan matchIndex saat ini (yang diketahui) ke kandidat
                    new_match_index_candidates.append(self.match_index.get(pid, 0))
            else:
                 # Jika RPC gagal (timeout/error), tambahkan matchIndex yang diketahui
                 new_match_index_candidates.append(self.match_index.get(pid, 0))

        # 3. Update Commit Index (Raft Rule Leader point 4)
        if len(new_match_index_candidates) >= required_votes:
            sorted_matches = sorted(new_match_index_candidates, reverse=True)
            # Dapatkan indeks N dimana N adalah kuorum
            new_commit_index = sorted_matches[required_votes - 1]

            if new_commit_index > self.commit_index:
                # Cek keamanan komitmen: entri harus berasal dari current_term
                if new_commit_index <= len(self.log) and self.log[new_commit_index - 1]['term'] == self.current_term:
                    old_commit_index = self.commit_index
                    self.commit_index = new_commit_index
                    self.base.log.info(f"Log committed up to index {self.commit_index} in Term {self.current_term}.")

                    # === PERBAIKAN: LEADER MENERAPKAN COMMAND ===
                    # Terapkan command dari last_applied hingga commit_index yang baru
                    apply_start_index = self.last_applied
                    apply_end_index = self.commit_index
                    
                    if apply_end_index > apply_start_index:
                        for i in range(apply_start_index, apply_end_index):
                            command = self.log[i]['command']
                            self.base.log.info(f"Leader applying committed command index {i+1}: {command}")
                            # Await agar state konsisten sebelum notifikasi waiter
                            await self.base.apply_command(command) 
                        
                        self.last_applied = apply_end_index
                    # === PERBAIKAN SELESAI ===

                    # Notifikasi waiters (setelah state machine diperbarui)
                    for idx in range(old_commit_index + 1, self.commit_index + 1):
                        waiter_event = self.base.commit_waiters.pop(idx, None)
                        if waiter_event:
                            waiter_event.set()
                
        await asyncio.sleep(Config.HEARTBEAT_INTERVAL / 1000)

    # --- REPLICATE COMMAND (Sinkron) ---
    async def replicate_command(self, command_str):
        if self.role != 'Leader':
            return False, "Not Leader"

        new_entry = {'term': self.current_term, 'command': command_str}
        self.log.append(new_entry)
        log_index_to_wait = len(self.log) 
        
        self.base.log.info(f"Leader appending new entry at index {log_index_to_wait}: {new_entry}")

        waiter = asyncio.Event()
        self.base.commit_waiters[log_index_to_wait] = waiter
        
        # Tidak perlu memanggil _leader_loop() secara manual, loop akan berjalan sendiri
        # dan mengambil entri baru pada iterasi berikutnya.

        try:
            # Tunggu hingga _leader_loop() berikutnya meng-commit dan men-set event ini
            await asyncio.wait_for(waiter.wait(), timeout=self.election_timeout * 2) 
            return True, "Log committed by Quorum"
        except asyncio.TimeoutError:
            self.base.log.error(f"Replication timeout for command at index {log_index_to_wait}. Leader may be partitioned.")
            if log_index_to_wait in self.base.commit_waiters:
                del self.base.commit_waiters[log_index_to_wait]
            return False, "Replication Timeout"

    # --- RPC Handlers ---

    async def handle_request_vote(self, request_term, candidate_id, last_log_index, last_log_term):
        if request_term > self.current_term:
            self.current_term = request_term
            self.role = 'Follower'
            self.voted_for = None
            self.leader_id = None
        
        vote_granted = False
        if request_term >= self.current_term and \
           (self.voted_for is None or self.voted_for == candidate_id) and \
           self._is_log_up_to_date(last_log_index, last_log_term):
            
            vote_granted = True
            self.voted_for = candidate_id
            self.base.election_timer_event.set() # Reset timer Follower

        return {'term': self.current_term, 'vote_granted': vote_granted}

    async def handle_append_entries(self, leader_term, leader_id, entries, leader_commit, prev_log_index, prev_log_term):
        if leader_term < self.current_term:
            return {'term': self.current_term, 'success': False}
        
        if leader_term >= self.current_term:
            self.current_term = leader_term
            self.role = 'Follower'
            self.leader_id = leader_id
            self.voted_for = None
            self.base.election_timer_event.set() # Reset timer

        # Pengecekan Log Consistency (Pindahkan ke atas sebelum Heartbeat)
        if prev_log_index > 0:
            if len(self.log) < prev_log_index or self.log[prev_log_index - 1]['term'] != prev_log_term:
                self.base.log.warning(f"Log mismatch at index {prev_log_index}. Log len: {len(self.log)}")
                return {'term': self.current_term, 'success': False}
        
        # Append Entries: Raft Rule 3.E & 3.F
        if entries:
            new_entries_start_index = prev_log_index
            # Hapus log yang konflik dan tambahkan entri baru
            self.log = self.log[:new_entries_start_index] + entries
            self.base.log.info(f"Follower {self.base.node_id} accepted {len(entries)} new entries. New length: {len(self.log)}")

        # Update Commit Index: Raft Rule 3.G
        if leader_commit > self.commit_index:
            old_commit_index = self.commit_index
            self.commit_index = min(leader_commit, len(self.log))
            
            # === PERBAIKAN: FOLLOWER MENERAPKAN COMMAND ===
            apply_start_index = self.last_applied
            apply_end_index = self.commit_index

            if apply_end_index > apply_start_index:
                for i in range(apply_start_index, apply_end_index):
                    self.base.log.info(f"Applying command index {i+1}: {self.log[i]['command']}")
                    asyncio.create_task(self.base.apply_command(self.log[i]['command'])) 
                
                self.last_applied = apply_end_index
            # === PERBAIKAN SELESAI ===
        
        return {'term': self.current_term, 'success': True}