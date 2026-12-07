
from fastapi import FastAPI
from datetime import datetime, timezone

app = FastAPI(
    title="Agentic AI Data Engineering Control Tower",
    description="AI-powered pipeline monitoring and incident management",
    version="1.0.0"
)


@app.get("/")
async def root():
    return {
        "application": "Agentic Data Engineering Control Tower",
        "status": "running"
    }


@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "service": "control-tower-api",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }
