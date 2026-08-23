from __future__ import annotations

from fastapi import APIRouter

from app.api.routes.health import router as health_router

api_router = APIRouter()
api_router.include_router(health_router, tags=["health"])


@api_router.get("/")
async def root() -> dict[str, str]:
    return {"service": "placard-monitoring", "status": "ok"}
