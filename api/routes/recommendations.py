from fastapi import APIRouter, Query, HTTPException
from api.db.postgres import db as pg_db
from api.db.clickhouse import ch_db
from api.models import RecommendationResponse

router = APIRouter()


@router.get("/recommendations", response_model=RecommendationResponse)
async def get_latest_recommendations(
    limit: int = Query(15, ge=1, le=50),
    offset: int = Query(0, ge=0),
):
    """
    Fetches real-time recommendations from PostgreSQL (hot path).
    Data is continuously updated by Spark Streaming.
    """
    try:
        async with pg_db.pool.acquire() as conn:
            query = """
                WITH latest_window AS (
                    SELECT MAX(window_end) as max_end FROM recommendations
                )
                SELECT r.* FROM recommendations r, latest_window
                WHERE r.window_end = latest_window.max_end
                ORDER BY r.total_score DESC
                LIMIT $1 OFFSET $2;
            """
            rows = await conn.fetch(query, limit, offset)
            if not rows:
                return {"window_end": None, "count": 0, "data": []}

            data = [dict(row) for row in rows]
            return {
                "window_end": data[0]["window_end"],
                "count": len(data),
                "data": data,
            }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Postgres error: {str(e)}")


@router.get("/analytics/top-items")
async def get_top_items(period: str = Query("daily", enum=["daily", "weekly"])):
    """
    Fetches historical top items from ClickHouse (cold path).
    Data is aggregated periodically by Airflow.
    """
    table = "daily_top_items" if period == "daily" else "weekly_top_items"
    date_col = "day" if period == "daily" else "week"
    
    query = f"""
        SELECT * FROM analytics_db.{table}
        WHERE {date_col} = (SELECT MAX({date_col}) FROM analytics_db.{table})
        ORDER BY rank ASC
        LIMIT 10
    """
    try:
        data = await ch_db.fetch_all(query)
        return {"period": period, "data": data}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"ClickHouse error: {str(e)}")


@router.get("/analytics/top-categories")
async def get_top_categories(period: str = Query("daily", enum=["daily", "weekly"])):
    """
    Fetches top-performing categories from ClickHouse.
    """
    table = "daily_top_categories" if period == "daily" else "weekly_top_categories"
    date_col = "day" if period == "daily" else "week"
    
    query = f"""
        SELECT * FROM analytics_db.{table}
        WHERE {date_col} = (SELECT MAX({date_col}) FROM analytics_db.{table})
        ORDER BY rank ASC
        LIMIT 10
    """
    try:
        data = await ch_db.fetch_all(query)
        return {"period": period, "data": data}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"ClickHouse error: {str(e)}")
