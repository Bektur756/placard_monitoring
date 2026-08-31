import asyncio
import logging

from fastapi import WebSocket, WebSocketDisconnect
from fastapi.websockets import WebSocketState

from app.queues.purchase_aggregates import PurchaseAggregateBatch
from app.schemas.payments import PaymentActivityWebSocketPayload


logger = logging.getLogger(__name__)
SEND_TIMEOUT_SECONDS = 2.0


class PaymentActivityWebSocketManager:
    def __init__(self) -> None:
        self._connections: set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self._connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        self._connections.discard(websocket)

    async def broadcast(self, items: PurchaseAggregateBatch) -> None:
        payload = PaymentActivityWebSocketPayload(items=items).model_dump(mode="json")
        await asyncio.gather(
            *(self._send(websocket, payload) for websocket in tuple(self._connections)),
            return_exceptions=True,
        )

    async def _send(self, websocket: WebSocket, payload: dict[str, object]) -> None:
        try:
            await asyncio.wait_for(websocket.send_json(payload), timeout=SEND_TIMEOUT_SECONDS)
        except TimeoutError:
            logger.warning("Payment activity WebSocket send timed out")
        except WebSocketDisconnect:
            self.disconnect(websocket)
        except RuntimeError as exc:
            if self._is_disconnected(websocket, exc):
                self.disconnect(websocket)
            else:
                logger.exception("Payment activity WebSocket send failed")
        except OSError:
            self.disconnect(websocket)

    @staticmethod
    def _is_disconnected(websocket: WebSocket, exc: RuntimeError) -> bool:
        if websocket.application_state is WebSocketState.DISCONNECTED:
            return True
        if websocket.client_state is WebSocketState.DISCONNECTED:
            return True

        message = str(exc).lower()
        return "close message has been sent" in message or "websocket is not connected" in message


payment_activity_websocket_manager = PaymentActivityWebSocketManager()
