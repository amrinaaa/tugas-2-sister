import aiohttp
import asyncio
import json
from src.utils.config import Config

class RPC:
    @staticmethod
    async def send(target_host, target_port, endpoint, payload):
        url = f"http://{target_host}:{target_port}/{endpoint}"
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload, timeout=0.5) as response:
                    if response.status == 200:
                        return await response.json()
                    else:
                        return {"success": False, "error": f"HTTP Error {response.status}"}
        except (aiohttp.ClientConnectorError, asyncio.TimeoutError):
            return {"success": False, "error": "Connection or Timeout Error"}

    @staticmethod
    async def broadcast(peers, endpoint, payload, exclude_id=None):
        tasks = []
        for peer_id, peer in peers.items():
            if peer_id != exclude_id:
                task = asyncio.create_task(
                    RPC.send(peer['host'], peer['port'], endpoint, payload)
                )
                tasks.append(task)
        
        # Mengembalikan list of results, mengabaikan yang gagal
        results = await asyncio.gather(*tasks, return_exceptions=True)
        return [res for res in results if not isinstance(res, Exception) and res and res.get('success')]
