import os
import asyncpg

class Database:
    def __init__(self):
        self.pool = None

    async def connect(self):
        self.pool = await asyncpg.create_pool(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=5432,
            database=os.getenv("POSTGRES_DB", "rec_db"),
            user=os.getenv("POSTGRES_USER", "rec_user"),
            password=os.getenv("POSTGRES_PASSWORD", "rec_pass"),
            min_size=5,
            max_size=20
        )

    async def disconnect(self):
        if self.pool:
            await self.pool.close()

db = Database()