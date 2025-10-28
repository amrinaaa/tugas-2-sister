import uuid
import asyncio
from aiohttp import web
from src.nodes.base_node import BaseNode
from src.communication.message_passing import RPC
import time
import json
from aiohttp_swagger3 import SwaggerDocs, SwaggerUiSettings # <--- 1. Impor Swagger

# --- Consistent Hash Ring Utility ---
class ConsistentHashRing:
    def __init__(self, nodes=None):
        self.ring = {}
        nodes = nodes or []
        for node in nodes:
            self.ring[int(node)] = hash(str(node))

    def get_node(self, key):
        if not self.ring:
            return None
        key_hash = hash(key)
        node_ids = sorted(self.ring.keys())
        target_node_id = node_ids[key_hash % len(node_ids)]
        return target_node_id

# --- Queue Node Implementation ---
class QueueNode(BaseNode):

    def __init__(self):
        super().__init__('queue_node')

        peer_ids = [int(pid) for pid in self.config.get_raft_peers().keys()]
        self.ring = ConsistentHashRing(nodes=peer_ids)

        self.queue_prefix = "queue:data:"
        self.in_flight_prefix = "queue:inflight:"
        self.replication_prefix = "queue:replica:"
        self.ACK_TIMEOUT = 30

        self.setup_custom_routes() 
        self.setup_swagger()
        asyncio.create_task(self.run_loop())


    # --- 2. Tambahkan fungsi setup_swagger ---
    def setup_swagger(self):
        """Mengkonfigurasi Swagger untuk memuat spesifikasi dari file YAML."""
        try:
            swagger = SwaggerDocs(
                self.app,
                swagger_ui_settings=SwaggerUiSettings(path="/swagger/"),
                spec_file="docs/api_spec_queue.yaml"
            )
            self.log.info("Swagger UI configured to load from docs/api_spec_queue.yaml at /swagger/")
        except FileNotFoundError:
            self.log.error("ERROR: docs/api_spec_queue.yaml not found. Swagger UI will likely be empty or fail.")
        except Exception as e:
            self.log.error(f"Error setting up Swagger from spec file: {e}")

    def setup_custom_routes(self):
        """Mendaftarkan semua rute (API publik dan internal)."""
        self.app.add_routes([
            web.post('/queue/produce', self.produce_message_handler),
            web.post('/queue/replicate', self.replicate_message_handler),
            web.post('/queue/consume', self.consume_message_handler),
            web.post('/queue/ack', self.ack_message_handler),
        ])

    async def run_loop(self):
        asyncio.create_task(self._check_in_flight_timeout())
        asyncio.create_task(self._handle_failed_peers())

    # --- Utility Methods ---
    def _get_replication_peer(self, target_node_id):
        sorted_nodes = sorted(self.ring.ring.keys())
        if not sorted_nodes:
            return None
        try:
            target_node_id_int = int(target_node_id)
            current_index = sorted_nodes.index(target_node_id_int)
            replica_index = (current_index + 1) % len(sorted_nodes)
            return sorted_nodes[replica_index]
        except (ValueError, TypeError):
             self.log.error(f"Error finding replication peer for {target_node_id}. Nodes: {sorted_nodes}")
             return None

    def _get_target_node(self, key):
        return self.ring.get_node(key)

    # --- API Handlers ---
    async def produce_message_handler(self, request):
        try:
            data = await request.json()
            key = data.get('key', str(uuid.uuid4()))
            message = data.get('message')

            target_node_id = self._get_target_node(key)
            if target_node_id is None:
                return web.json_response({"success": False, "error": "No available queue nodes"}, status=503)

            if target_node_id != int(self.node_id):
                target_peer = self.peers.get(target_node_id)
                if target_peer:
                    response = await RPC.send(target_peer['host'], target_peer['port'], 'queue/produce', data)
                    status_code = 200 if isinstance(response, dict) and response.get('success') else 307
                    return web.json_response(response, status=status_code)
                return web.json_response({"success": False, "error": "Target node not found"}, status=503)

            message_id = str(uuid.uuid4())
            message_data_str = f"{message_id}:{key}:{message}"
            queue_key = self.queue_prefix + str(self.node_id)
            await self.redis.rpush(queue_key, message_data_str)

            replica_id = self._get_replication_peer(self.node_id)
            if replica_id and replica_id != int(self.node_id):
                replica_peer = self.peers.get(replica_id)
                if replica_peer:
                    asyncio.create_task(
                        RPC.send(replica_peer['host'], replica_peer['port'], 'queue/replicate',
                                 {'message_data': message_data_str, 'primary_id': self.node_id})
                    )

            self.metrics.increment('queue_messages_processed')
            self.log.info(f"Message {message_id} produced and replication initiated.")
            return web.json_response({"success": True, "message_id": message_id})

        except Exception as e:
            self.log.error(f"Queue produce critical failure: {e}", exc_info=True)
            return web.json_response({"success": False, "error": "Internal Server Error during production"}, status=500)


    async def replicate_message_handler(self, request):
        data = await request.json()
        message_data_str = data.get('message_data')
        primary_id = data.get('primary_id')

        if message_data_str and primary_id:
            replica_key = self.replication_prefix + str(primary_id)
            parts = message_data_str.split(':', 1)
            if len(parts) > 0:
                message_id = parts[0]
                await self.redis.hset(replica_key, message_id, message_data_str)
                self.log.debug(f"Received replica for {message_id} from primary {primary_id}")
                return web.json_response({"success": True})

        return web.json_response({"success": False, "error": "Invalid replica data"})


    async def consume_message_handler(self, request):
        try:
            try:
                data = await request.json()
                key = data.get('key', 'default')
            except json.JSONDecodeError:
                data = {}
                key = 'default'

            target_node_id = self._get_target_node(key)
            if target_node_id is None:
                return web.json_response({"success": False, "error": "No available queue nodes"}, status=503)

            if target_node_id != int(self.node_id):
                target_peer = self.peers.get(target_node_id)
                if target_peer:
                    response = await RPC.send(target_peer['host'], target_peer['port'], 'queue/consume', data)
                    status_code = 200
                    if isinstance(response, dict):
                         is_success = response.get('success', False)
                         # Jika peer mengembalikan 404, teruskan 404
                         if 'error' in response and 'No messages' in response['error']:
                             status_code = 404
                         elif not is_success:
                             status_code = 307
                    else:
                        status_code = 307
                    return web.json_response(response, status=status_code)

                return web.json_response({"success": False, "error": "Target node not found"}, status=503)

            queue_key = self.queue_prefix + str(self.node_id)
            in_flight_key = self.in_flight_prefix + str(self.node_id)
            message_data_str = await self.redis.lpop(queue_key)

            if not message_data_str:
                return web.json_response({"success": False, "error": "No messages in queue"}, status=404)

            message_parts = message_data_str.split(':', 2)
            if len(message_parts) < 3:
                self.log.error(f"Corrupted message found: {message_data_str}. Requeuing.")
                await self.redis.lpush(queue_key, message_data_str)
                return web.json_response({"success": False, "error": "Corrupted message encountered"}, status=500)

            message_id = message_parts[0]
            original_key = message_parts[1]
            message_content = message_parts[2]

            in_flight_data = {
                'timestamp': time.time(),
                'message': message_data_str,
                'key': original_key
            }
            await self.redis.hset(in_flight_key, message_id, json.dumps(in_flight_data))

            self.metrics.increment('queue_messages_processed')
            self.log.info(f"Message {message_id} consumed (in-flight).")

            return web.json_response({
                "success": True,
                "message_id": message_id,
                "message": message_content
            })
        except Exception as e:
            self.log.error(f"Consume handler error: {e}", exc_info=True)
            return web.json_response({"success": False, "error": "Internal Server Error"}, status=500)

    async def ack_message_handler(self, request):
        try:
            data = await request.json()
            message_id = data.get('message_id')
            if not message_id:
                return web.json_response({"success": False, "error": "message_id is required"}, status=400)

            in_flight_key = self.in_flight_prefix + str(self.node_id)
            if not await self.redis.hexists(in_flight_key, message_id):
                 self.log.warning(f"ACK for {message_id} received, but not in local in-flight.")
                 return web.json_response({"success": False, "error": "Message not found or already acknowledged/timed out"}, status=404)

            result = await self.redis.hdel(in_flight_key, message_id)

            if result == 1:
                self.log.info(f"Message {message_id} acknowledged and removed.")
                return web.json_response({"success": True})
            else:
                self.log.warning(f"ACK failed during HDEL for {message_id}. Already removed?")
                return web.json_response({"success": False, "error": "Message disappeared during ACK processing"}, status=404)

        except json.JSONDecodeError:
            return web.json_response({"success": False, "error": "Invalid JSON payload"}, status=400)
        except Exception as e:
            self.log.error(f"ACK handler error: {e}", exc_info=True)
            return web.json_response({"success": False, "error": "Internal Server Error"}, status=500)


    # --- Internal Background Tasks ---
    async def _check_in_flight_timeout(self):
        while True:
            await asyncio.sleep(self.ACK_TIMEOUT / 3)
            in_flight_key = self.in_flight_prefix + str(self.node_id)
            current_time = time.time()
            try:
                in_flight_messages = await self.redis.hgetall(in_flight_key)
            except Exception as redis_e:
                self.log.error(f"Failed to get in-flight messages: {redis_e}")
                continue

            messages_to_requeue_ids = []
            messages_to_requeue_data = []
            for message_id, data_json in in_flight_messages.items():
                 try:
                    data = json.loads(data_json)
                    timestamp = data.get('timestamp', 0)
                    message_data_str = data.get('message')
                    if message_data_str and (current_time - timestamp > self.ACK_TIMEOUT):
                        messages_to_requeue_ids.append(message_id)
                        messages_to_requeue_data.append(message_data_str)
                        self.log.warning(f"Message {message_id} timed out. Requeuing.")
                 except json.JSONDecodeError:
                    self.log.error(f"Corrupted in-flight data for {message_id}. Removing.")
                    messages_to_requeue_ids.append(message_id)

            if messages_to_requeue_data:
                queue_key = self.queue_prefix + str(self.node_id)
                await self.redis.lpush(queue_key, *messages_to_requeue_data)
                self.log.info(f"Requeued {len(messages_to_requeue_data)} timed-out messages.")

            if messages_to_requeue_ids:
                await self.redis.hdel(in_flight_key, *messages_to_requeue_ids)


    async def _handle_failed_peers(self):
       while True:
            check_interval = getattr(self.config, 'FAILURE_CHECK_INTERVAL', 5)
            await asyncio.sleep(check_interval)

            failed_peers = self.failure_detector.get_failed_nodes()
            if not failed_peers:
                continue

            my_id_int = int(self.node_id)
            primary_queue_key = self.queue_prefix + str(self.node_id)
            processed_failed_ids = set()

            if not self.ring.ring:
                self.log.warning("Hash ring is empty, cannot handle failed peers.")
                continue

            sorted_nodes = sorted(self.ring.ring.keys())
            if my_id_int not in sorted_nodes:
                 self.log.error(f"Current node {my_id_int} not in ring {sorted_nodes}. Aborting failure handling.")
                 continue

            my_index = sorted_nodes.index(my_id_int)

            for failed_id_int in failed_peers:
                if failed_id_int in processed_failed_ids or failed_id_int == my_id_int:
                    continue
                if failed_id_int not in sorted_nodes:
                    self.log.warning(f"Ignoring failed peer {failed_id_int} not in current ring.")
                    continue

                # --- Handover Data REPLIKA ---
                prev_index = (my_index - 1 + len(sorted_nodes)) % len(sorted_nodes)
                my_primary_id = sorted_nodes[prev_index]
                if failed_id_int == my_primary_id:
                    replica_key = self.replication_prefix + str(failed_id_int)
                    try:
                        replica_data = await self.redis.hgetall(replica_key)
                        if replica_data:
                            self.log.warning(f"Taking over REPLICA data from FAILED primary {failed_id_int}.")
                            messages = list(replica_data.values())
                            if messages:
                                await self.redis.rpush(primary_queue_key, *messages)
                                self.log.info(f"Moved {len(messages)} replica messages to my primary queue.")
                            await self.redis.delete(replica_key)
                            processed_failed_ids.add(failed_id_int)
                    except Exception as e:
                        self.log.error(f"Error during replica handover from {failed_id_int}: {e}")

                # --- Handover Data IN-FLIGHT ---
                try:
                    failed_index = sorted_nodes.index(failed_id_int)
                    successor_index = (failed_index + 1) % len(sorted_nodes)
                    successor_id = sorted_nodes[successor_index]
                except ValueError:
                    self.log.error(f"Failed node {failed_id_int} disappeared from ring during processing?")
                    continue

                if successor_id == my_id_int:
                    in_flight_key_failed = self.in_flight_prefix + str(failed_id_int)
                    try:
                        in_flight_data_failed = await self.redis.hgetall(in_flight_key_failed)
                        if in_flight_data_failed:
                            self.log.warning(f"Taking over IN-FLIGHT data from FAILED node {failed_id_int}.")
                            messages_to_requeue = []
                            for data_json in in_flight_data_failed.values():
                                try:
                                    data = json.loads(data_json)
                                    msg_str = data.get('message')
                                    if msg_str:
                                        messages_to_requeue.append(msg_str)
                                except json.JSONDecodeError:
                                    self.log.error(f"Corrupted in-flight data from {failed_id_int}.")

                            if messages_to_requeue:
                                await self.redis.lpush(primary_queue_key, *messages_to_requeue)
                                self.log.info(f"Requeued {len(messages_to_requeue)} in-flight messages from {failed_id_int} to my primary queue.")
                            await self.redis.delete(in_flight_key_failed)
                            processed_failed_ids.add(failed_id_int)
                    except Exception as e:
                        self.log.error(f"Error during in-flight handover from {failed_id_int}: {e}")