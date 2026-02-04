import clickhouse_connect
import asyncio
from config import CLICKHOUSE_HOST, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, CLICKHOUSE_DB, CLICKHOUSE_HTTP_PORT

class ClickHouseDatabase:
    """
    ClickHouse database handler with a consistent interface for the FastAPI app.
    Uses clickhouse-connect (synchronous) but wraps calls in executors for async compatibility.
    """
    def __init__(self):
        self.client = None

    async def connect(self):
        """Initialize ClickHouse connection."""
        if not self.client:
            self.client = clickhouse_connect.get_client(
                host=CLICKHOUSE_HOST,
                port=CLICKHOUSE_HTTP_PORT,
                username=CLICKHOUSE_USER,
                password=CLICKHOUSE_PASSWORD,
                database=CLICKHOUSE_DB
            )
        return self.client

    async def disconnect(self):
        """Close ClickHouse connection."""
        if self.client:
            self.client.close()
            self.client = None

    async def fetch_all(self, query: str):
        """
        Executes a query and returns results as a list of dictionaries.
        Runs the blocking call in a thread pool to avoid blocking the event loop.
        """
        if not self.client:
            try:
                await self.connect()
            except Exception as e:
                print(f"❌ ClickHouse reconnection failed: {e}")
                return []
            
        if not self.client:
            return []
            
        loop = asyncio.get_event_loop()
        try:
            # client.query is blocking, so we run it in an executor
            result = await loop.run_in_executor(None, self.client.query, query)
            return [dict(zip(result.column_names, row)) for row in result.result_rows]
        except Exception as e:
            print(f"❌ ClickHouse query failed: {e}")
            return []

# Singleton instance
ch_db = ClickHouseDatabase()
