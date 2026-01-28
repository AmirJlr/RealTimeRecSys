from fastapi import APIRouter, Query, HTTPException
from api.db.postgres import db
from models import RecommendationResponse

router = APIRouter()


@router.get("/recommendations", response_model=RecommendationResponse)
async def get_latest_recommendations(
    limit: int = Query(15, ge=1, le=50),
    offset: int = Query(0, ge=0),
):
    # This query ensures only the LATEST single window is returned
    query = """
        WITH latest_window AS (
            SELECT MAX(window_end) as max_end FROM recommendations
        )
        SELECT r.* FROM recommendations r, latest_window
        WHERE r.window_end = latest_window.max_end
        ORDER BY r.total_score DESC
        LIMIT $1 OFFSET $2;
    """
    try:
        async with db.pool.acquire() as conn:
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
        raise HTTPException(status_code=500, detail=f"Database error: {str(e)}")
