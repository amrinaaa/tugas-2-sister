import time
import logging

class Metrics:
    def __init__(self, node_id):
        self.node_id = node_id
        self.log = logging.getLogger(f"Metrics-{node_id}")
        self.metrics = {
            "lock_requests": 0,
            "lock_grants": 0,
            "cache_hits": 0,
            "cache_misses": 0,
            "invalidation_count": 0,
            "queue_messages_processed": 0,
            "raft_leader_changes": 0
        }
    
    def increment(self, metric_name):
        if metric_name in self.metrics:
            self.metrics[metric_name] += 1
    
    def log_metrics(self):
        self.log.info(f"[{self.node_id}] Current Metrics: {self.metrics}")