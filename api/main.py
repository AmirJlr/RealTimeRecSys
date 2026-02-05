from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from contextlib import asynccontextmanager
from api.db.postgres import db as pg_db
from api.db.clickhouse import ch_db
from api.routes import recommendations
import os


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Connect to both databases with error handling
    try:
        await pg_db.connect()
        print("✅ Connected to PostgreSQL")
    except Exception as e:
        print(f"❌ Failed to connect to PostgreSQL: {e}")

    try:
        await ch_db.connect()
        print("✅ Connected to ClickHouse")
    except Exception as e:
        print(f"❌ Failed to connect to ClickHouse: {e}")
        
    yield
    
    # Disconnect from both
    await pg_db.disconnect()
    await ch_db.disconnect()


app = FastAPI(title="Realtime Recommendation API", lifespan=lifespan)

# Mount static files
static_path = os.path.join(os.path.dirname(__file__), "static")
app.mount("/static", StaticFiles(directory=static_path), name="static")

app.include_router(recommendations.router, tags=["Recommendations"])


# Add this to serve the HTML file
@app.get("/", include_in_schema=False)
async def root():
    # Points to api/static/index.html
    return FileResponse(os.path.join(static_path, "index.html"))

@app.get("/realtime", include_in_schema=False)
async def realtime_page():
    return FileResponse(os.path.join(static_path, "realtime.html"))

@app.get("/analytics", include_in_schema=False)
async def analytics_page():
    return FileResponse(os.path.join(static_path, "analytics.html"))


@app.get("/favicon.ico", include_in_schema=False)
async def favicon():
    return FileResponse(os.path.join(static_path, "favicon.svg"))


@app.get("/health")
async def health_check():
    return {"status": "online"}
