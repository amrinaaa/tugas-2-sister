# File: src/main.py
import asyncio
import logging
import os
from src.utils.config import Config
from src.nodes.lock_manager import LockManagerNode
from src.nodes.queue_node import QueueNode
from src.nodes.cache_node import CacheNode
from src.nodes.base_node import BaseNode

# Setup logging dasar
logging.basicConfig(level=logging.INFO, 
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

async def main():
    config = Config()
    
    if config.NODE_TYPE == 'lock_manager':
        node = LockManagerNode()
    elif config.NODE_TYPE == 'queue_node':
        node = QueueNode() 
    elif config.NODE_TYPE == 'cache_node':
        node = CacheNode()
    else:
        logging.error(f"Unknown NODE_TYPE: {config.NODE_TYPE}")
        return

    try:
        await node.start()
    except KeyboardInterrupt:
        logging.info(f"{config.NODE_TYPE} Node {config.NODE_ID} shutting down.")
    except Exception as e:
        logging.error(f"Critical error in node {config.NODE_ID}: {e}", exc_info=True)

if __name__ == '__main__':
    logging.info("Starting distributed sync system...")
    try:
        # Jalankan loop utama
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except RuntimeError as e:
        # Menangani kesalahan saat asyncio.run dipanggil lagi di lingkungan tertentu
        if "cannot run" in str(e):
            # Ini adalah fallback untuk sistem yang sudah memiliki loop yang berjalan
            asyncio.get_event_loop().run_until_complete(main())
        else:
            raise