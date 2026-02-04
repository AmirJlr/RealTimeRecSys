import os
import asyncpg
from config import POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD

class Database:
    def __init__(self):
        self.pool = None

    async def connect(self):
        try:
            self.pool = await asyncpg.create_pool(
                host=POSTGRES_HOST,
                port=POSTGRES_PORT,
                database=POSTGRES_DB,
                user=POSTGRES_USER,
                password=POSTGRES_PASSWORD,
                min_size=5,
                max_size=20,
            )
        except Exception as e:
            print(f"❌ Failed to create Postgres pool: {e}")
            self.pool = None
            raise e

    async def disconnect(self):
        if self.pool:
            await self.pool.close()
            self.pool = None

    async def fetch(self, query: str, *args):
        """Execute a query and return results."""
        if not self.pool:
            try:
                await self.connect()
            except:
                return []
        
        if not self.pool:
            return []

        async with self.pool.acquire() as conn:
            return await conn.fetch(query, *args)


db = Database()
