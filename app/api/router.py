from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from app.config.settings import settings
from app.websocket.payment_activity import payment_activity_websocket_manager


api_router = APIRouter()


@api_router.get("/health", tags=["health"])
async def healthcheck() -> dict[str, str]:
    return {"status": "ok", "service": settings.app_name}


@api_router.websocket("/ws/payments")
async def payment_activity(websocket: WebSocket) -> None:
    await payment_activity_websocket_manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        payment_activity_websocket_manager.disconnect(websocket)
