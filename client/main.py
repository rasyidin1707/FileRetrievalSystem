import argparse
import asyncio
import json
import logging
import os
from pathlib import Path
from typing import AsyncIterator

import aiohttp
from aiohttp import ClientSession, WSMsgType


DEFAULT_SERVER = "http://localhost:8000"
DEFAULT_TOKEN = "devtoken"
DEFAULT_FILE = "data/report.zip"
DEFAULT_CLIENT_ID = "restaurant1"
CHUNK_SIZE = 1024 * 1024  # 1MB

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("client")


async def ensure_sample_file(path: Path, size_mb: int = 10):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and path.stat().st_size >= size_mb * 1024 * 1024:
        return
    logger.info("Generating sample file at %s (~%d MB)", path, size_mb)
    # Write pseudo-random but deterministic content
    chunk = os.urandom(1024 * 1024)  # 1MB
    async with aiofiles_open(path, "wb") as f:  # type: ignore
        for _ in range(size_mb):
            await f.write(chunk)


# Lazy import to avoid mandatory dependency if not used elsewhere
_aiofiles_open = None


def aiofiles_open(*args, **kwargs):
    global _aiofiles_open
    if _aiofiles_open is None:
        import aiofiles  # type: ignore

        _aiofiles_open = aiofiles.open
    # Return the async context manager / file object without awaiting
    return _aiofiles_open(*args, **kwargs)


async def file_chunker(path: Path) -> AsyncIterator[bytes]:
    async with aiofiles_open(path, "rb") as f:  # type: ignore
        while True:
            data = await f.read(CHUNK_SIZE)
            if not data:
                break
            yield data


async def handle_download_command(session: ClientSession, server_base: str, token: str, client_id: str, payload: dict):
    file_path = payload.get("file_path", "/data/report.zip")
    job_id = payload["job_id"]
    upload_url = payload.get("upload_url") or f"/upload/{job_id}"

    # Map "/data/report.zip" to local relative path by default
    if file_path.startswith("/data/"):
        local_file = Path("data") / Path(file_path).name
    else:
        local_file = Path(file_path)

    if not local_file.exists():
        logger.error("Requested file not found: %s", local_file)
        # Optionally send an error over WS if we tracked it
        return

    target = f"{server_base.rstrip('/')}{upload_url}?client_id={client_id}&filename={local_file.name}"
    headers = {"X-Auth-Token": token}
    total = 0
    logger.info("Uploading %s to %s", local_file, target)

    async def gen():
        nonlocal total
        async for chunk in file_chunker(local_file):
            total += len(chunk)
            if total % (5 * 1024 * 1024) < len(chunk):
                logger.info("Uploaded ~%0.1f MB", total / (1024 * 1024))
            yield chunk

    async with session.post(target, data=gen(), headers=headers, timeout=aiohttp.ClientTimeout(total=3600)) as resp:
        if resp.status != 200:
            text = await resp.text()
            logger.error("Upload failed: %s %s", resp.status, text)
        else:
            data = await resp.json()
            logger.info("Upload completed: %s", data)


async def run_agent(server_base: str, token: str, client_id: str, sample_file: Path, generate_mb: int):
    # Ensure sample file exists
    await ensure_sample_file(sample_file, size_mb=generate_mb)

    ws_url = server_base.rstrip("/").replace("http://", "ws://").replace("https://", "wss://")
    ws_url = f"{ws_url}/ws?client_id={client_id}&token={token}"

    async with aiohttp.ClientSession() as session:
        backoff = 1
        while True:
            try:
                logger.info("Connecting to %s", ws_url)
                async with session.ws_connect(ws_url, heartbeat=30) as ws:
                    logger.info("Connected as %s", client_id)
                    backoff = 1
                    # Send initial heartbeat/info
                    await ws.send_str(json.dumps({"type": "hello", "client_id": client_id}))

                    async for msg in ws:
                        if msg.type == WSMsgType.TEXT:
                            try:
                                data = json.loads(msg.data)
                            except Exception:
                                continue
                            mtype = data.get("type")
                            if mtype == "download_file":
                                await handle_download_command(session, server_base, token, client_id, data)
                            elif mtype in {"ping"}:
                                await ws.send_str(json.dumps({"type": "heartbeat"}))
                        elif msg.type == WSMsgType.ERROR:
                            logger.error("WebSocket error: %s", ws.exception())
                            break
            except Exception as e:
                logger.warning("Connection error: %s", e)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Client File Agent")
    p.add_argument("--server", default=DEFAULT_SERVER, help="Server base URL, e.g., http://localhost:8000")
    p.add_argument("--token", default=DEFAULT_TOKEN, help="Shared auth token")
    p.add_argument("--id", dest="client_id", default=DEFAULT_CLIENT_ID, help="Client ID")
    p.add_argument("--file", dest="file_path", default=DEFAULT_FILE, help="Local report file path")
    p.add_argument("--generate-mb", type=int, default=10, help="Generate sample file size in MB if missing")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        asyncio.run(run_agent(args.server, args.token, args.client_id, Path(args.file_path), args.generate_mb))
    except KeyboardInterrupt:
        logger.info("Client stopped")


if __name__ == "__main__":
    main()
