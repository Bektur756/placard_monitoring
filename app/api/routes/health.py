from __future__ import annotations

from fastapi import APIRouter
from sqlalchemy import text

from app.config.settings import settings
from app.database.db import async_session

router = APIRouter()


@router.get("/health")
async def healthcheck() -> dict[str, str]:
    return {"status": "ok", "service": settings.app_name}


@router.get("/health/db")
async def database_healthcheck() -> dict[str, str]:
    async with async_session() as session:
        await session.execute(text("SELECT 1"))
    return {"status": "ok", "database": "reachable"}
