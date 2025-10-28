from aiohttp import web
from src.nodes.base_node import BaseNode
from src.communication.message_passing import RPC
import asyncio
import time
from collections import OrderedDict
import json
from aiohttp_swagger3 import SwaggerDocs, SwaggerUiSettings

# States MESI
M, E, S, I = "Modified", "Exclusive", "Shared", "Invalid"

class CacheNode(BaseNode):

    def __init__(self):
        super().__init__('cache_node')
        self.cache = OrderedDict()
        self.CACHE_SIZE = 100
        self.CACHE_DIR_KEY = "cache:directory:"
        self.CACHE_HOLDERS_KEY = ":holders"

        self.setup_custom_routes()
        # --- 3. Panggil setup_swagger ---
        self.setup_swagger()
        # Jalankan loop background setelah setup
        asyncio.create_task(self.run_loop())


    # --- 2. Tambahkan fungsi setup_swagger ---
    def setup_swagger(self):
        """Mengkonfigurasi Swagger untuk memuat spesifikasi dari file YAML."""
        try:
            swagger = SwaggerDocs(
                self.app,
                swagger_ui_settings=SwaggerUiSettings(path="/swagger/"),
                # --- Gunakan spec_file untuk Cache ---
                spec_file="docs/api_spec_cache.yaml"
            )
            self.log.info("Swagger UI configured to load from docs/api_spec_cache.yaml at /swagger/")
        except FileNotFoundError:
            self.log.error("ERROR: docs/api_spec_cache.yaml not found. Swagger UI will likely be empty or fail.")
        except Exception as e:
            self.log.error(f"Error setting up Swagger from spec file: {e}")

    def setup_custom_routes(self):
        """Mendaftarkan semua rute (API publik dan internal MESI)."""

        self.app.add_routes([
            web.post('/cache/read', self.read_handler),
            web.post('/cache/write', self.write_handler),
            web.post('/cache/invalidate', self.invalidate_handler),
            web.post('/cache/update_data', self.update_data_handler),
        ])

    async def run_loop(self):
        while True:
            await asyncio.sleep(10)
            self.metrics.log_metrics()

    ## --- Cache Replacement Policy (LRU) ---

    def _update_lru(self, key):
        """Pindahkan item yang baru diakses ke akhir OrderedDict."""
        if key in self.cache:
            self.cache.move_to_end(key)
            if 'timestamp' in self.cache[key]:
                 self.cache[key]['timestamp'] = time.time()


    async def _perform_write_back(self, key, data_to_write=None):
        """Helper untuk Write-Back dari state M ke Redis Directory."""
        dir_key = self.CACHE_DIR_KEY + key
        holders_key = dir_key + self.CACHE_HOLDERS_KEY

        data = data_to_write if data_to_write is not None else self.cache.get(key, {}).get('data')

        if data is None:
            self.log.warning(f"Write-back skipped for key '{key}': data is None.")
            try: await self.redis.srem(holders_key, str(self.node_id))
            except Exception: pass
            return

        try:
            async with self.redis.pipeline(transaction=True) as pipe:
                pipe.hset(dir_key, 'value', data)
                pipe.hset(dir_key, 'state', S)
                pipe.srem(holders_key, str(self.node_id))
                await pipe.execute()

            self.metrics.increment('cache_write_backs')
            self.log.warning(f"Write-Back: Key '{key}' (Modified) written back to Directory.")

        except Exception as redis_e:
            self.log.error(f"Write-Back failed for key '{key}': {redis_e}")


    async def _apply_lru(self):
        """Hapus item LRU jika cache penuh dan tangani Write-Back."""
        while len(self.cache) > self.CACHE_SIZE:
            try:
                # Ambil item pertama (paling lama) dari OrderedDict
                lru_key, lru_item = self.cache.popitem(last=False)
            except KeyError:
                 break

            lru_state = lru_item.get('state')
            if lru_state == M:
                await self._perform_write_back(lru_key, lru_item.get('data'))
            elif lru_state in [E, S]:
                dir_key = self.CACHE_DIR_KEY + lru_key
                try: await self.redis.srem(dir_key + self.CACHE_HOLDERS_KEY, str(self.node_id))
                except Exception: pass

            self.log.info(f"LRU Eviction: key '{lru_key}' evicted.")


    ## --- Cache Coherence Handlers ---

    async def read_handler(self, request):
        data = await request.json()
        key = data.get('key')
        dir_key = self.CACHE_DIR_KEY + key
        holders_key = dir_key + self.CACHE_HOLDERS_KEY

        cache_entry = self.cache.get(key)
        current_state = cache_entry.get('state', I) if cache_entry else I

        if current_state in [M, E, S]:
            self._update_lru(key)
            self.metrics.increment('cache_hits')
            return web.json_response({"success": True, "data": cache_entry['data'], "state": current_state, "source": "cache"})

        # CACHE MISS atau Invalid (I)
        self.metrics.increment('cache_misses')

        try: # Tambahkan try-except untuk akses Redis
            directory_data = await self.redis.hgetall(dir_key)
            directory_value = directory_data.get('value')
            directory_holders_str = await self.redis.smembers(holders_key)
            directory_holders = {h for h in directory_holders_str}
        except Exception as e:
            self.log.error(f"Redis error during read miss for key {key}: {e}")
            return web.json_response({"success": False, "error": "Directory service error"}, status=503)


        if directory_value is None:
            return web.json_response({"success": False, "error": "Data not found in memory"}, status=404)

        # Tentukan state baru: Exclusive jika tidak ada holder lain
        other_holders = directory_holders - {str(self.node_id)}
        new_local_state = E if not other_holders else S

        # Update Cache Lokal
        self.cache[key] = {
            'data': directory_value,
            'state': new_local_state,
            'timestamp': time.time()
        }
        await self._apply_lru()

        # Update Directory: Tambahkan diri sebagai holder
        try:
            await self.redis.sadd(holders_key, str(self.node_id))
        except Exception as e:
            self.log.error(f"Failed to add self to holders for key {key}: {e}")
        return web.json_response({"success": True, "data": directory_value, "state": new_local_state, "source": "memory"})


    async def write_handler(self, request):
        try: # Tambahkan try block utama
            data = await request.json()
            key = data.get('key')
            new_value = data.get('value')
            if key is None or new_value is None:
                return web.json_response({"success": False, "error": "Key and value required"}, status=400)

            dir_key = self.CACHE_DIR_KEY + key
            holders_key = dir_key + self.CACHE_HOLDERS_KEY

            cache_entry = self.cache.get(key)
            current_state = cache_entry.get('state', I) if cache_entry else I

            # --- Write Hit (M atau E) ---
            if current_state in [M, E]:
                self.cache[key]['data'] = new_value
                self.cache[key]['state'] = M
                self._update_lru(key)
                return web.json_response({"success": True, "message": f"Local Write Success ({current_state} -> M)"})

            # --- Write Miss atau S/I ---
            try:
                holders_list_str = await self.redis.smembers(holders_key)
                holders_list = {int(h) for h in holders_list_str}
            except Exception as e:
                self.log.error(f"Failed to get holders for key {key} on write: {e}")
                holders_list = set()

            other_holders = holders_list - {int(self.node_id)}

            # Broadcast Invalidate
            if other_holders:
                invalidate_tasks = []
                for holder_id in other_holders:
                    peer = self.peers.get(holder_id)
                    if peer:
                        task = asyncio.create_task(
                            RPC.send(peer['host'], peer['port'], 'cache/invalidate', {'key': key})
                        )
                        invalidate_tasks.append(task)
                await asyncio.gather(*invalidate_tasks, return_exceptions=True)
                self.metrics.increment('invalidation_count')

            # Update State Lokal ke M
            self.cache[key] = {'data': new_value, 'state': M, 'timestamp': time.time()}
            await self._apply_lru()

            # Update Directory (Write-Through Example)
            try:
                async with self.redis.pipeline(transaction=True) as pipe:
                    pipe.hset(dir_key, 'value', new_value)
                    current_holders_str_atomic = await self.redis.smembers(holders_key)
                    if current_holders_str_atomic:
                        pipe.srem(holders_key, *current_holders_str_atomic)
                    pipe.sadd(holders_key, str(self.node_id))
                    await pipe.execute()
            except Exception as e:
                self.log.error(f"Failed to update directory on write for key {key}: {e}")

            return web.json_response({"success": True, "message": f"Write Success ({current_state} -> M, Invalidated peers)"})

        except json.JSONDecodeError:
            return web.json_response({"success": False, "error": "Invalid JSON"}, status=400)
        except Exception as e:
            self.log.error(f"Write handler error for key {data.get('key','N/A')}: {e}", exc_info=True)
            return web.json_response({"success": False, "error": "Internal Server Error"}, status=500)


    async def invalidate_handler(self, request):
        """Handler internal untuk invalidasi."""
        try:
            data = await request.json()
            key = data.get('key')
            if not key:
                return web.json_response({"success": False, "error": "Key required"}, status=400)

            if key in self.cache:
                cache_entry = self.cache[key]
                current_state = cache_entry.get('state')

                if current_state == M:
                    await self._perform_write_back(key, cache_entry.get('data'))

                # Invalidate: Ubah state ke I atau hapus
                self.cache[key]['state'] = I
                self.log.info(f"Cache {key} locally invalidated by remote request.")

            return web.json_response({"success": True})

        except json.JSONDecodeError:
            return web.json_response({"success": False, "error": "Invalid JSON"}, status=400)
        except Exception as e:
             self.log.error(f"Invalidate handler error for key {data.get('key','N/A')}: {e}", exc_info=True)
             return web.json_response({"success": False, "error": "Internal Server Error"}, status=500)


    async def update_data_handler(self, request):
        """Handler internal untuk update propagation (jika digunakan)."""
        try:
            data = await request.json()
            key = data.get('key')
            value = data.get('value')
            if key is None or value is None:
                return web.json_response({"success": False, "error": "Key and value required"}, status=400)

            self.cache[key] = {'data': value, 'state': S, 'timestamp': time.time()}
            self._update_lru(key)
            await self._apply_lru() 
            self.log.info(f"Cache {key} updated via propagation.")

            return web.json_response({"success": True})

        except json.JSONDecodeError:
            return web.json_response({"success": False, "error": "Invalid JSON"}, status=400)
        except Exception as e:
            self.log.error(f"Update data handler error for key {data.get('key','N/A')}: {e}", exc_info=True)
            return web.json_response({"success": False, "error": "Internal Server Error"}, status=500)