import argparse
import asyncio
import json
import logging
import os
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional

import aiofiles
import requests
from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect, Security
from fastapi.responses import JSONResponse
from starlette.websockets import WebSocketState
from fastapi.security.api_key import APIKeyHeader


# ----------------------------
# Config and Logging
# ----------------------------

DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8000
DEFAULT_TOKEN = "devtoken"  # Shared secret for demo; override in prod
DEFAULT_DOWNLOADS_DIR = "downloads"
DEFAULT_TIMEOUT_SECONDS = 300

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("server")


# ----------------------------
# Connection and Transfer Managers
# ----------------------------


class ConnectionManager:
    def __init__(self):
        self._clients: Dict[str, WebSocket] = {}
        self._lock = asyncio.Lock()

    async def connect(self, client_id: str, websocket: WebSocket):
        async with self._lock:
            self._clients[client_id] = websocket
            logger.info("Client connected: %s (total=%d)", client_id, len(self._clients))

    async def disconnect(self, client_id: str):
        async with self._lock:
            if client_id in self._clients:
                self._clients.pop(client_id, None)
                logger.info("Client disconnected: %s (total=%d)", client_id, len(self._clients))

    async def get(self, client_id: str) -> Optional[WebSocket]:
        async with self._lock:
            return self._clients.get(client_id)

    async def send_json(self, client_id: str, data: dict):
        ws = await self.get(client_id)
        if not ws:
            raise RuntimeError(f"Client {client_id} not connected")
        if ws.application_state != WebSocketState.CONNECTED:
            raise RuntimeError(f"Client {client_id} websocket not connected")
        await ws.send_json(data)


@dataclass
class TransferContext:
    client_id: str
    filename: str
    future: asyncio.Future
    target_path: Path


class TransferManager:
    def __init__(self):
        self._pending: Dict[str, TransferContext] = {}
        self._lock = asyncio.Lock()

    async def create(self, client_id: str, filename: str, target_path: Path) -> str:
        job_id = str(uuid.uuid4())
        fut: asyncio.Future = asyncio.get_event_loop().create_future()
        ctx = TransferContext(client_id=client_id, filename=filename, future=fut, target_path=target_path)
        async with self._lock:
            self._pending[job_id] = ctx
        return job_id

    async def get(self, job_id: str) -> Optional[TransferContext]:
        async with self._lock:
            return self._pending.get(job_id)

    async def pop(self, job_id: str) -> Optional[TransferContext]:
        async with self._lock:
            return self._pending.pop(job_id, None)


# ----------------------------
# FastAPI App and Dependencies
# ----------------------------


def create_app(shared_token: str, downloads_dir: Path, timeout_seconds: int) -> FastAPI:
    app = FastAPI(title="File Retrieval Server", version="1.0.0")

    manager = ConnectionManager()
    transfers = TransferManager()
    downloads_dir.mkdir(parents=True, exist_ok=True)

    # API Key header for Swagger "Authorize" support
    api_key_header = APIKeyHeader(name="X-Auth-Token", auto_error=False)

    async def verify_api_key(api_key: Optional[str] = Security(api_key_header)):
        if not api_key or api_key != shared_token:
            raise HTTPException(status_code=401, detail="Unauthorized")
        return api_key

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/")
    async def root():
        return {
            "name": "File Retrieval Server",
            "status": "ok",
            "hint": "Use /health, /clients, POST /download/{client_id}",
        }

    @app.get("/clients")
    async def list_clients():
        # Not locking for a quick snapshot is acceptable here; not returning WS objects
        async with manager._lock:  # noqa: SLF001 for brevity
            return {"clients": list(manager._clients.keys())}

    @app.websocket("/ws")
    async def websocket_endpoint(websocket: WebSocket):
        # Verify token via query param for simplicity
        qp = websocket.query_params
        client_id = qp.get("client_id")
        token = qp.get("token")
        if not client_id or not token or token != shared_token:
            await websocket.close(code=4401)
            return
        await websocket.accept()
        await manager.connect(client_id, websocket)
        try:
            while True:
                # Receive heartbeats or ignore traffic; keep connection alive
                try:
                    msg = await asyncio.wait_for(websocket.receive_text(), timeout=60.0)
                    # Optional: log heartbeats or status
                    if msg:
                        # Expect small JSON like {"type":"heartbeat"}
                        try:
                            data = json.loads(msg)
                            if data.get("type") == "heartbeat":
                                await websocket.send_text(json.dumps({"type": "heartbeat_ack"}))
                        except Exception:
                            pass
                except asyncio.TimeoutError:
                    # Send ping via text to keep alive
                    try:
                        await websocket.send_text(json.dumps({"type": "ping"}))
                    except Exception:
                        break
        except WebSocketDisconnect:
            pass
        finally:
            await manager.disconnect(client_id)

    @app.post("/download/{client_id}")
    async def trigger_download(client_id: str, api_key: str = Security(verify_api_key)):
        # Ensure client is connected
        ws = await manager.get(client_id)
        if not ws:
            raise HTTPException(status_code=404, detail="Client not connected")

        # For demo, fixed remote path and filename
        filename = "report.zip"
        target_path = downloads_dir / f"{client_id}_{filename}"
        job_id = await transfers.create(client_id, filename, target_path)
        logger.info("Created transfer job %s for client %s -> %s", job_id, client_id, target_path)

        # Ask client to start upload
        await manager.send_json(client_id, {
            "type": "download_file",
            "job_id": job_id,
            "file_path": "/data/report.zip",
            "upload_url": f"/upload/{job_id}",
        })

        # Wait for completion
        ctx = await transfers.get(job_id)
        if not ctx:
            raise HTTPException(status_code=500, detail="Transfer context missing")
        try:
            await asyncio.wait_for(ctx.future, timeout=timeout_seconds)
        except asyncio.TimeoutError:
            await transfers.pop(job_id)
            raise HTTPException(status_code=504, detail="Timed out waiting for upload")

        return {"status": "ok", "job_id": job_id, "saved_to": str(target_path)}

    @app.post("/upload/{job_id}")
    async def upload(job_id: str, request: Request, api_key: str = Security(verify_api_key)):
        client_id = request.query_params.get("client_id")
        filename = request.query_params.get("filename", "report.zip")
        if not client_id:
            raise HTTPException(status_code=400, detail="Missing client_id query param")

        ctx = await transfers.get(job_id)
        if not ctx:
            raise HTTPException(status_code=404, detail="Transfer job not found")
        if ctx.client_id != client_id:
            raise HTTPException(status_code=403, detail="Client mismatch for this job")

        # Ensure path
        target_path = ctx.target_path
        target_path.parent.mkdir(parents=True, exist_ok=True)

        total = 0
        try:
            async with aiofiles.open(target_path, "wb") as f:
                async for chunk in request.stream():
                    if not chunk:
                        continue
                    await f.write(chunk)
                    total += len(chunk)
                    if total % (5 * 1024 * 1024) < len(chunk):  # every ~5MB
                        logger.info("Receiving %s: %0.1f MB", target_path.name, total / (1024 * 1024))
        except Exception as e:
            logger.exception("Failed to write upload: %s", e)
            # Fail the future
            popped = await transfers.pop(job_id)
            if popped and not popped.future.done():
                popped.future.set_exception(e)
            raise HTTPException(status_code=500, detail="Upload failed")

        # Complete the future
        popped = await transfers.pop(job_id)
        if popped and not popped.future.done():
            popped.future.set_result({"bytes": total, "path": str(target_path)})

        return JSONResponse({"status": "ok", "bytes": total, "saved_to": str(target_path)})

    # Expose helpers on app state for CLI usage if needed
    app.state.manager = manager
    app.state.transfers = transfers
    app.state.downloads_dir = downloads_dir
    app.state.shared_token = shared_token
    app.state.timeout_seconds = timeout_seconds
    return app


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="File Retrieval Server")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Server host bind")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Server port bind")
    parser.add_argument("--token", default=DEFAULT_TOKEN, help="Shared auth token")
    parser.add_argument("--downloads-dir", default=DEFAULT_DOWNLOADS_DIR, help="Directory to save downloads")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_SECONDS, help="Download wait timeout (s)")

    sub = parser.add_subparsers(dest="command")
    # CLI trigger for download via REST call
    dl = sub.add_parser("download", help="Trigger a download via REST API")
    dl.add_argument("client_id", help="Client ID to request file from")
    dl.add_argument("--server", default="http://localhost:8000", help="Server base URL")
    dl.add_argument("--token", default=DEFAULT_TOKEN, help="Shared auth token (for REST call)")

    return parser.parse_args(argv)


def run_cli_download(server_base: str, client_id: str, token: str):
    url = f"{server_base.rstrip('/')}/download/{client_id}"
    logger.info("Triggering download for %s via %s", client_id, url)
    resp = requests.post(url, headers={"X-Auth-Token": token}, timeout=600)
    if resp.status_code != 200:
        logger.error("Request failed: %s %s", resp.status_code, resp.text)
        sys.exit(1)
    logger.info("Success: %s", resp.json())


def main(argv=None):
    args = parse_args(argv)

    if args.command == "download":
        run_cli_download(args.server, args.client_id, args.token)
        return

    # Start server
    downloads_dir = Path(args.downloads_dir)
    app = create_app(shared_token=args.token, downloads_dir=downloads_dir, timeout_seconds=args.timeout)

    import uvicorn

    logger.info("Starting server on %s:%d, downloads=%s", args.host, args.port, downloads_dir)
    if args.host in {"0.0.0.0", "::"}:
        logger.info("Open http://127.0.0.1:%d or http://localhost:%d in your browser", args.port, args.port)
    uvicorn.run(app, host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
