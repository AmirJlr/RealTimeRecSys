import clickhouse_connect
from config import CLICKHOUSE_HOST, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, CLICKHOUSE_DB


client = clickhouse_connect.get_client(
    host=CLICKHOUSE_HOST,      
    port=8123,            
    username=CLICKHOUSE_USER,
    password=CLICKHOUSE_PASSWORD,
    database=CLICKHOUSE_DB
)


def get_clickhouse_client():
    return client