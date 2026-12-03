"""ZAIQA POS - real-time sync server (FastAPI + WebSockets).

Storage:
  * If DATABASE_URL is set  -> state is kept in PostgreSQL (survives restarts/redeploys).
  * If not set              -> state is kept in zaiqa_live_state.json (local testing only).
"""
import asyncio
import json
import os
from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_FILE = os.path.join(BASE_DIR, "zaiqa_live_state.json")
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
EMPTY_STATE: Dict[str, Any] = {
    "products": [], "orders": [], "expenses": [], "stockAuditLogs": [], "nextToken": 101,
}

app = FastAPI(title="ZAIQA POS Real-Time Sync Server")


# ---------------------------------------------------------------- storage
def _db():
    import psycopg2  # imported lazily so local file mode needs no driver
    return psycopg2.connect(DATABASE_URL, connect_timeout=10)


def init_storage() -> None:
    if not DATABASE_URL:
        return
    conn = _db()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                """CREATE TABLE IF NOT EXISTS app_state (
                       id INT PRIMARY KEY,
                       data JSONB NOT NULL,
                       updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                   )"""
            )
    finally:
        conn.close()


def load_state() -> Dict[str, Any]:
    if DATABASE_URL:
        conn = _db()
        try:
            with conn, conn.cursor() as cur:
                cur.execute("SELECT data FROM app_state WHERE id = 1")
                row = cur.fetchone()
                return row[0] if row else dict(EMPTY_STATE)
        finally:
            conn.close()
    if os.path.exists(DATA_FILE):
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return dict(EMPTY_STATE)


def save_state(state: Dict[str, Any]) -> None:
    if DATABASE_URL:
        from psycopg2.extras import Json
        conn = _db()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO app_state (id, data, updated_at) VALUES (1, %s, NOW())
                       ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = NOW()""",
                    (Json(state),),
                )
        finally:
            conn.close()
        return
    with open(DATA_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, ensure_ascii=False)


@app.on_event("startup")
async def _startup() -> None:
    try:
        await asyncio.to_thread(init_storage)
    except Exception as exc:  # keep the server up so /health still answers
        print(f"[ZAIQA] storage init failed: {exc}")


# ---------------------------------------------------------------- websockets
class ConnectionManager:
    def __init__(self) -> None:
        self.active: List[WebSocket] = []

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket) -> None:
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast(self, message: dict) -> None:
        payload = json.dumps(message, ensure_ascii=False)
        for conn in list(self.active):
            try:
                await conn.send_text(payload)
            except Exception:
                self.disconnect(conn)


manager = ConnectionManager()


class StockOutPayload(BaseModel):
    isOutOfStock: bool
    staff_name: Optional[str] = "Kitchen Staff"


class StatePushPayload(BaseModel):
    state: Dict[str, Any]
    source: Optional[str] = "device"


# ---------------------------------------------------------------- routes
@app.get("/")
def serve_index():
    html_path = os.path.join(BASE_DIR, "index.html")
    if os.path.exists(html_path):
        return FileResponse(html_path)
    return {"status": "ZAIQA backend running. Place index.html in the same folder."}


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/api/state")
async def get_state():
    return await asyncio.to_thread(load_state)


@app.post("/api/state")
async def replace_state(payload: StatePushPayload):
    await asyncio.to_thread(save_state, payload.state)
    await manager.broadcast({"type": "STATE_UPDATED", "state": payload.state, "source": payload.source})
    return {"ok": True}


@app.patch("/api/products/{product_id}/stock-out")
async def toggle_stock_out(product_id: int, payload: StockOutPayload):
    state = await asyncio.to_thread(load_state)
    now_str = datetime.now().strftime("%I:%M:%S %p")
    for p in state.get("products", []):
        if p["id"] == product_id:
            p["isOutOfStock"] = payload.isOutOfStock
            p["updatedBy"] = payload.staff_name or "Kitchen Staff"
            p["updatedAt"] = now_str
            state.setdefault("stockAuditLogs", []).insert(0, {
                "id": int(datetime.now().timestamp() * 1000),
                "itemName": p["name"],
                "action": "OUT OF STOCK" if payload.isOutOfStock else "RESTOCKED / AVAILABLE",
                "staff": p["updatedBy"],
                "time": now_str,
            })
            await asyncio.to_thread(save_state, state)
            await manager.broadcast({"type": "STATE_UPDATED", "state": state})
            return {"ok": True, "product": p}
    raise HTTPException(404, "Product not found")


@app.post("/api/reset-day")
async def reset_day():
    state = await asyncio.to_thread(load_state)
    state["orders"] = []
    state["expenses"] = []
    state["stockAuditLogs"] = []
    state["nextToken"] = 101
    for p in state.get("products", []):
        p["isOutOfStock"] = False
    await asyncio.to_thread(save_state, state)
    await manager.broadcast({"type": "STATE_UPDATED", "state": state, "source": "reset-day"})
    return {"ok": True}


@app.websocket("/ws/sync")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(ws)
