from fastapi import FastAPI
from fastapi.responses import FileResponse
from contextlib import asynccontextmanager
from api.db.postgres import db as pg_db
from api.db.clickhouse import ch_db
from api.routes import recommendations
import os


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Connect to both databases
    await pg_db.connect()
    await ch_db.connect()
    yield
    # Disconnect from both
    await pg_db.disconnect()
    await ch_db.disconnect()


app = FastAPI(title="Realtime Recommendation API", lifespan=lifespan)

app.include_router(recommendations.router, tags=["Recommendations"])


# Add this to serve the HTML file
@app.get("/", include_in_schema=False)
async def root():
    # Points to api/static/index.html
    return FileResponse(os.path.join(os.path.dirname(__file__), "static", "index.html"))


@app.get("/health")
async def health_check():
    return {"status": "online"}
