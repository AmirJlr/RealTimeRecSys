import clickhouse_connect
from config import CLICKHOUSE_HOST, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, CLICKHOUSE_DB, CLICKHOUSE_HTTP_PORT


client = clickhouse_connect.get_client(
    host=CLICKHOUSE_HOST,      
    port=CLICKHOUSE_HTTP_PORT,            
    username=CLICKHOUSE_USER,
    password=CLICKHOUSE_PASSWORD,
    database=CLICKHOUSE_DB
)


def get_clickhouse_client():
    return client


async def get_analytical_data(query: str):
    """
    Executes a query on ClickHouse and returns the results as a list of dictionaries.
    """
    result = client.query(query)
    # result.result_rows is a list of tuples
    # result.column_names is a list of column names
    return [dict(zip(result.column_names, row)) for row in result.result_rows]