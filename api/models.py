from pydantic import BaseModel
from datetime import datetime
from typing import List, Optional


class RecommendationItem(BaseModel):
    rank: int
    item_id: str
    item_category: Optional[str]
    item_brand: Optional[str]
    total_score: float
    event_count: int
    unique_users: int
    avg_rating: float
    engagement_rate: float
    window_start: datetime
    window_end: datetime
    processed_at: datetime


class RecommendationResponse(BaseModel):
    window_end: Optional[datetime]
    count: int
    data: List[RecommendationItem]