# File Retrieval System (Server ↔ Client via WebSocket + Streaming Upload)

Design and reference implementation of a system where a cloud-hosted server can request and securely receive a ~100MB file from any on‑premise client behind NAT (no public IP). The client maintains a local file and streams it back to the server upon request.

## Features

- Persistent WebSocket from client to server; server tracks connected clients.
- Server triggers a file transfer for a `client_id` via REST API or CLI.
- Client uploads the file to the server via async streaming (no full file in memory).
- Server writes the stream to `downloads/<client_id>_report.zip` and logs progress.
- Basic shared-secret authentication on WebSocket and REST endpoints.
- Asyncio-based, FastAPI server, aiohttp client, aiofiles for I/O.

## Tech Stack

- Python 3.10+
- FastAPI (REST + WebSocket)
- aiohttp (client WS + HTTP streaming)
- aiofiles (async disk I/O)
- requests (simple CLI trigger)
- uvicorn (local dev server)
- optional: tqdm (not required; progress via logs)

## Repo Structure

- `server/main.py` — FastAPI server with WebSocket endpoint and upload handler
- `client/main.py` — Python agent for clients that connects to the server and streams file uploads
- `requirements.txt` — dependencies
- `downloads/` — created at runtime to store received files
- `data/` — generated sample file location for the client (default)

## Prerequisites

- Python 3.10 or higher
- Recommended: virtual environment (venv)

## Setup

1. Create and activate a virtualenv

   - Linux/macOS
     - `python3 -m venv .venv`
     - `source .venv/bin/activate`
   - Windows (PowerShell)
     - `python -m venv .venv`
     - `.venv\Scripts\Activate.ps1`

2. Install dependencies

   - `pip install -r requirements.txt`

## Running the Server

- Basic run
  - `python server/main.py`

- Options
  - `--host` Host to bind (default `0.0.0.0`)
  - `--port` Port to bind (default `8000`)
  - `--token` Shared secret token (default `devtoken`)
  - `--downloads-dir` Directory to store files (default `downloads`)
  - `--timeout` Timeout in seconds for a transfer to complete (default `300`)

Example:

```
python server/main.py --host 0.0.0.0 --port 8000 --token mysecret
```

Why you can’t browse to 0.0.0.0:

- `0.0.0.0` is a bind address (listen on all interfaces), not a routable address. Browsers will show ERR_ADDRESS_INVALID for `http://0.0.0.0:8000/`.
- To access locally, open `http://localhost:8000` or `http://127.0.0.1:8000`.
- From another machine on the LAN, use the server’s LAN IP, e.g., `http://192.168.1.50:8000`.

Health and inspection endpoints:

- `GET http://localhost:8000/health`
- `GET http://localhost:8000/clients`

## Running Clients

Each client runs an agent that connects out to the server and waits for commands. The agent also ensures a sample file exists at `data/report.zip` (relative to your working directory) and will generate one if missing.

Basic run (restaurant1):

```
python client/main.py --id restaurant1 --server http://localhost:8000 --token mysecret
```

Run another client (restaurant2):

```
python client/main.py --id restaurant2 --server http://localhost:8000 --token mysecret
```

Options:

- `--server` Server base URL (default `http://localhost:8000`)
- `--token` Shared secret token (default `devtoken`)
- `--id` Client ID (default `restaurant1`)
- `--file` Local file path (default `data/report.zip`)
- `--generate-mb` Size of sample file to generate if missing (default `10`) — set to `100` for ~100MB

Generate ~100MB sample:

```
python client/main.py --id restaurant1 --generate-mb 100
```

## Triggering a Download

You can trigger server → client download via REST or CLI. The server will send a command to the client over WebSocket and then wait for the client to upload to `/upload/{job_id}`.

### REST API

PowerShell has two common ways to call REST. Use either:

- Using curl.exe (native curl flags):
  - `curl.exe -X POST -H "X-Auth-Token: mysecret" http://localhost:8000/download/restaurant1`

- Using Invoke-RestMethod (PowerShell cmdlet):
  - `Invoke-RestMethod -Method POST -Headers @{"X-Auth-Token"="mysecret"} -Uri http://localhost:8000/download/restaurant1`

Expected JSON response on success includes saved path:

```
{
  "status": "ok",
  "job_id": "<uuid>",
  "saved_to": "downloads/restaurant1_report.zip"
}
```

### CLI (built into server)

From a separate shell (server must be running):

```
# Option A: put global flags before subcommand
python server/main.py --token mysecret download restaurant1 --server http://localhost:8000

# Option B: use the subcommand's own --token flag
python server/main.py download restaurant1 --server http://localhost:8000 --token mysecret
```

## Security Notes

- This sample uses a shared secret token for both WebSocket and REST endpoints:
  - WebSocket: `wss://.../ws?client_id=<id>&token=<token>`
  - REST: Send header `X-Auth-Token: <token>`
- For production:
  - Serve over TLS (HTTPS/WSS)
  - Use per-client credentials/claims and proper auth (mTLS, JWT with short TTLs)
  - Persist state and audit logs
  - Consider back-pressure control and stricter limits

## Implementation Details

- The server keeps an in-memory map of connected clients via WebSocket.
- On `POST /download/{client_id}`:
  - Create a job ID and a pending transfer context
  - Send a `download_file` message via WebSocket to the client
  - Wait for the client to POST the file stream to `/upload/{job_id}`
  - Stream write to `downloads/<client_id>_report.zip`
- The client listens for `download_file` and uploads using streaming chunks (1MB) without loading the entire file into memory.
- Logging shows progress every ~5MB on both sides.
- Swagger UI usage: click “Authorize” and enter the shared token in the `X-Auth-Token` API key field, then open `POST /download/{client_id}`, type the client id (e.g., `restaurant1`) into the path field, and Execute.

## Troubleshooting

- Ensure the client connects successfully: check server logs and `GET /clients`.
- Verify you are using the same `--token` on server and clients.
- NAT traversal is handled because the upload is always an outbound connection from the client to the server.
- Increase `--timeout` on the server for slower networks.

## Example End-to-End (Local)

1. Start server:
   - `python server/main.py --token devtoken`
2. Start a client:
   - `python client/main.py --id restaurant1 --token devtoken --generate-mb 50`
3. Trigger download via REST:
   - `curl -X POST -H "X-Auth-Token: devtoken" http://localhost:8000/download/restaurant1`
4. Check saved file:
  - `ls downloads/` → `restaurant1_report.zip`
  - `ls data/` → `report.zip`

## Troubleshooting

- Port already in use (Windows WinError 10048):
  - You already have a server running on port 8000. Stop the previous server (Ctrl+C in its terminal) or use a different port: `python server/main.py --port 8001 --token mysecret`.
- PowerShell REST commands:
  - Use either `curl.exe -X POST -H "X-Auth-Token: mysecret" http://localhost:8000/download/restaurant1` or `Invoke-RestMethod -Method POST -Headers @{"X-Auth-Token"="mysecret"} -Uri http://localhost:8000/download/restaurant1`.
- Verify file integrity (optional):
  - `Get-FileHash data\report.zip`
  - `Get-FileHash downloads\restaurant1_report.zip`
  - Hashes should match for identical content.
## Verify Script

- After a transfer completes, compare sizes and SHA256 hashes:
  - `python scripts/verify.py --client-id restaurant1`
  - Optional flags:
    - `--source` Path to source file (default `data/report.zip`)
    - `--dest-dir` Downloads directory (default `downloads`)

## Submit As .zip

- From repo root, create the archive with just the required items:
  - `Compress-Archive -Path server,client,requirements.txt,README.md,scripts,.gitignore -DestinationPath FileRetrievalSystem.zip -Force`

## Submit Via GitHub

- Initialize and commit:
  - `git init`
  - `git add .gitignore server client requirements.txt README.md scripts`
  - `git commit -m "File Retrieval System: server+client, README"`
  - `git branch -M main`
  - `git remote add origin https://github.com/<your-username>/FileRetrievalSystem.git`
  - `git push -u origin main`

### Create the GitHub repo (two easy options)

- Web UI:
  - Go to `https://github.com/new`
  - Repository name: `FileRetrievalSystem`
  - Visibility: Public or Private
  - Don’t initialize with README (optional; you already have one)
  - Click “Create repository”, then follow the `git remote add`/`git push` commands shown.

- GitHub CLI (if installed):
  - `gh repo create FileRetrievalSystem --public --source . --remote origin --push`
