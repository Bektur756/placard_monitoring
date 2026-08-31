from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.router import api_router
from app.config.settings import settings
from app.database.db import close_db, init_db
from app.lifespan_tasks.payment_activity_ws_worker import payment_activity_ws_worker
from app.lifespan_tasks.purchase_event_consumer import purchase_event_consumer


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    payment_activity_ws_worker.start()
    purchase_event_consumer.start()
    try:
        yield
    finally:
        await purchase_event_consumer.stop()
        await payment_activity_ws_worker.stop()
        await close_db()


def create_app() -> FastAPI:
    app = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        debug=settings.debug,
        lifespan=lifespan,
    )
    app.router.routes.extend(api_router.routes)
    return app


app = create_app()
