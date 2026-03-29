"""
server.py  —  WeatherCore Main Server
======================================
  • TCP server  (port 9000) — receives weather data from weather_fetcher
  • WebSocket server (port 8765) — broadcasts to all clients (browser + desktop)
  • Tracks all connections for the server monitor

Applications Required:
  - Python 3.8+
  - pip install websockets PyJWT bcrypt

Run:
  python server/server.py
"""

import asyncio
import socket
import ssl
import json
import sqlite3
import time
import struct
import logging
import signal
import os
import sys
from datetime import datetime
from collections import deque

import websockets
import jwt
import bcrypt

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    TCP_HOST, TCP_PORT, WS_HOST, WS_PORT,
    CERT_FILE, KEY_FILE, DB_PATH,
    JWT_SECRET, JWT_ALGORITHM, JWT_EXPIRY_H,
    DEMO_USERNAME, DEMO_PASSWORD
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SERVER] %(levelname)s  %(message)s"
)
log = logging.getLogger("Server")

# ─── GLOBAL STATE ──────────────────────────────────────────────────────────────
ws_clients: dict        = {}    # ws → {addr, connected_at, msgs_sent}
latest_reading: dict    = {}
fetcher_connected: bool = False
fetcher_peer: str       = ""
reading_count: int      = 0
history_queue           = deque(maxlen=200)

# Connection event log (for monitor)
connection_log: deque = deque(maxlen=500)

def log_event(kind: str, detail: str):
    entry = {"ts": datetime.utcnow().isoformat(), "kind": kind, "detail": detail}
    connection_log.appendleft(entry)
    log.info("[EVENT] %s — %s", kind, detail)


# ─── DATABASE ──────────────────────────────────────────────────────────────────
def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS weather_readings (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp   TEXT,
            temperature REAL,
            humidity    REAL,
            pressure    REAL,
            feels_like  REAL,
            wind_kph    REAL,
            wind_dir    TEXT,
            condition   TEXT,
            city        TEXT,
            sensor_id   TEXT
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            username      TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            role          TEXT DEFAULT 'viewer'
        )
    """)
    hashed = bcrypt.hashpw(DEMO_PASSWORD.encode(), bcrypt.gensalt()).decode()
    c.execute(
        "INSERT OR IGNORE INTO users (username, password_hash, role) VALUES (?,?,?)",
        (DEMO_USERNAME, hashed, "admin")
    )
    conn.commit()
    conn.close()
    log.info("Database ready: %s", DB_PATH)


def store_reading(data: dict):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        INSERT INTO weather_readings
        (timestamp,temperature,humidity,pressure,feels_like,wind_kph,wind_dir,condition,city,sensor_id)
        VALUES (?,?,?,?,?,?,?,?,?,?)
    """, (
        data.get("timestamp"), data.get("temperature"), data.get("humidity"),
        data.get("pressure"),  data.get("feels_like"),  data.get("wind_kph"),
        data.get("wind_dir"),  data.get("condition"),   data.get("city"),
        data.get("sensor_id")
    ))
    conn.commit()
    conn.close()


def fetch_recent(limit=50):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    c = conn.cursor()
    c.execute("SELECT * FROM weather_readings ORDER BY id DESC LIMIT ?", (limit,))
    rows = [dict(r) for r in c.fetchall()]
    conn.close()
    return list(reversed(rows))


def authenticate_user(username: str, password: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT password_hash, role FROM users WHERE username=?", (username,))
    row = c.fetchone()
    conn.close()
    if row and bcrypt.checkpw(password.encode(), row[0].encode()):
        payload = {
            "sub": username, "role": row[1],
            "iat": int(time.time()),
            "exp": int(time.time()) + JWT_EXPIRY_H * 3600
        }
        return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)
    return None


def verify_token(token: str):
    return jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])


# ─── SOCKET OPTIONS ────────────────────────────────────────────────────────────
def configure_tcp_server_socket(sock: socket.socket):
    """
    SO_REUSEADDR  — rebind immediately after restart (avoids TIME_WAIT block)
    SO_KEEPALIVE  — detect dead fetcher connections automatically
    SO_RCVBUF     — 64 KB receive buffer for burst data
    SO_SNDBUF     — 64 KB send buffer
    TCP_NODELAY   — disable Nagle; send ACKs immediately
    TCP_KEEPIDLE  — probe after 10s idle  (Linux only)
    TCP_KEEPINTVL — probe every 5s        (Linux only)
    TCP_KEEPCNT   — drop after 3 failures (Linux only)
    """
    sock.setsockopt(socket.SOL_SOCKET,  socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET,  socket.SO_KEEPALIVE, 1)
    sock.setsockopt(socket.SOL_SOCKET,  socket.SO_RCVBUF,    65536)
    sock.setsockopt(socket.SOL_SOCKET,  socket.SO_SNDBUF,    65536)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY,  1)
    if hasattr(socket, "TCP_KEEPIDLE"):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE,  10)
    if hasattr(socket, "TCP_KEEPINTVL"):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL,  5)
    if hasattr(socket, "TCP_KEEPCNT"):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT,    3)


# ─── TCP HANDLER ───────────────────────────────────────────────────────────────
async def handle_fetcher(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    global fetcher_connected, fetcher_peer, latest_reading, reading_count

    peer = "{}:{}".format(*writer.get_extra_info("peername"))
    fetcher_peer = peer
    fetcher_connected = True
    log_event("TCP_CONNECT", f"Weather fetcher connected from {peer}")
    await broadcast_status()

    try:
        while True:
            # Read 4-byte length header (partial-read safe)
            try:
                header = await asyncio.wait_for(reader.readexactly(4), timeout=60)
            except asyncio.TimeoutError:
                log_event("TCP_TIMEOUT", f"Fetcher {peer} timed out (60s)")
                break
            except asyncio.IncompleteReadError:
                log_event("TCP_EOF", f"Fetcher {peer} disconnected (EOF)")
                break

            msg_len = struct.unpack("!I", header)[0]

            try:
                raw = await asyncio.wait_for(reader.readexactly(msg_len), timeout=30)
            except (asyncio.TimeoutError, asyncio.IncompleteReadError):
                log_event("TCP_PARTIAL", f"Incomplete payload from {peer}")
                break

            try:
                data = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                log_event("TCP_ERROR", f"Malformed JSON from {peer}")
                continue

            reading_count += 1
            data["_server_received"] = datetime.utcnow().isoformat()
            latest_reading = data
            history_queue.append(data)
            store_reading(data)

            log.info("Reading #%d from %s: %.1f°C  %d%%  %.1fhPa  [%s]",
                     reading_count, data.get("city","?"),
                     data.get("temperature",0), data.get("humidity",0),
                     data.get("pressure",0),    data.get("condition",""))

            # ACK back to fetcher
            ack = json.dumps({"status": "ok", "reading_id": reading_count}).encode()
            writer.write(struct.pack("!I", len(ack)) + ack)
            await writer.drain()

            # Broadcast live reading to all WebSocket clients
            await broadcast_to_clients({"type": "reading", **data})

    except Exception as e:
        log.exception("Fetcher handler error: %s", e)
    finally:
        fetcher_connected = False
        fetcher_peer = ""
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        log_event("TCP_DISCONNECT", f"Fetcher {peer} disconnected")
        await broadcast_to_clients({"type": "fetcher_offline"})
        await broadcast_status()


# ─── WEBSOCKET BROADCAST ───────────────────────────────────────────────────────
async def broadcast_to_clients(data: dict):
    if not ws_clients:
        return
    message = json.dumps(data)
    dead = []
    for ws, meta in list(ws_clients.items()):
        try:
            await ws.send(message)
            meta["msgs_sent"] += 1
        except websockets.exceptions.ConnectionClosed:
            dead.append(ws)
    for ws in dead:
        ws_clients.pop(ws, None)
        log_event("WS_DROP", f"Client {ws.remote_address} dropped mid-broadcast")


async def broadcast_status():
    """Send current connection status to all clients."""
    await broadcast_to_clients(build_status_msg())


def build_status_msg() -> dict:
    return {
        "type": "server_status",
        "fetcher_connected": fetcher_connected,
        "fetcher_peer":      fetcher_peer,
        "ws_client_count":   len(ws_clients),
        "ws_clients": [
            {
                "address":      meta["addr"],
                "connected_at": meta["connected_at"],
                "msgs_sent":    meta["msgs_sent"],
            }
            for meta in ws_clients.values()
        ],
        "reading_count":     reading_count,
        "latest":            latest_reading,
    }


# ─── WEBSOCKET HANDLER ─────────────────────────────────────────────────────────
async def ws_handler(websocket):
    peer = "{}:{}".format(*websocket.remote_address)
    log_event("WS_CONNECT", f"Client connected from {peer}")

    # Auth
    try:
        raw = await asyncio.wait_for(websocket.recv(), timeout=15)
        msg = json.loads(raw)
    except (asyncio.TimeoutError, json.JSONDecodeError, websockets.exceptions.ConnectionClosed):
        await websocket.close()
        return

    token = None
    if msg.get("type") == "login":
        token = authenticate_user(msg.get("username",""), msg.get("password",""))
        if not token:
            await websocket.send(json.dumps({"type": "error", "error": "invalid_credentials"}))
            log_event("WS_AUTH_FAIL", f"Bad login attempt from {peer}")
            return
        await websocket.send(json.dumps({"type": "auth_ok", "token": token}))
        log_event("WS_AUTH_OK", f"{msg.get('username')} authenticated from {peer}")
    elif msg.get("type") == "auth":
        try:
            verify_token(msg.get("token",""))
            token = msg["token"]
            await websocket.send(json.dumps({"type": "auth_ok"}))
            log_event("WS_AUTH_OK", f"Token auth from {peer}")
        except Exception:
            await websocket.send(json.dumps({"type": "error", "error": "invalid_token"}))
            log_event("WS_AUTH_FAIL", f"Invalid token from {peer}")
            return
    else:
        await websocket.send(json.dumps({"type": "error", "error": "auth_required"}))
        return

    # Register client
    ws_clients[websocket] = {
        "addr":         peer,
        "connected_at": datetime.utcnow().isoformat(),
        "msgs_sent":    0,
    }
    await broadcast_status()

    # Send history + current state
    history = fetch_recent(50)
    await websocket.send(json.dumps({"type": "history", "data": history}))
    await websocket.send(json.dumps(build_status_msg()))

    # Handle incoming commands (search city, get history, get log)
    try:
        async for raw in websocket:
            try:
                cmd = json.loads(raw)
                await handle_ws_command(websocket, cmd)
            except json.JSONDecodeError:
                pass
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        ws_clients.pop(websocket, None)
        log_event("WS_DISCONNECT", f"Client {peer} disconnected")
        await broadcast_status()


async def handle_ws_command(ws, cmd: dict):
    """Handle commands sent by any client (browser or desktop)."""
    ctype = cmd.get("type")

    if ctype == "get_history":
        limit = min(cmd.get("limit", 50), 200)
        rows = fetch_recent(limit)
        await ws.send(json.dumps({"type": "history", "data": rows}))

    elif ctype == "get_log":
        await ws.send(json.dumps({"type": "conn_log", "data": list(connection_log)}))

    elif ctype == "get_status":
        await ws.send(json.dumps(build_status_msg()))

    elif ctype == "ping":
        await ws.send(json.dumps({"type": "pong", "ts": datetime.utcnow().isoformat()}))


# ─── SERVER STARTUP ────────────────────────────────────────────────────────────
async def start_tcp_server():
    raw = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    configure_tcp_server_socket(raw)
    raw.bind((TCP_HOST, TCP_PORT))
    raw.setblocking(False)
    server = await asyncio.start_server(handle_fetcher, sock=raw, limit=2**20)
    log.info("TCP server on %s:%d", TCP_HOST, TCP_PORT)
    return server


async def start_ws_server():
    ssl_ctx = None
    if os.path.exists(CERT_FILE) and os.path.exists(KEY_FILE):
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ssl_ctx.load_cert_chain(CERT_FILE, KEY_FILE)
        ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        log.info("TLS enabled — WSS mode")
    else:
        log.warning("No certs found — running plain WS (run gen_certs.bat for TLS)")

    server = await websockets.serve(
        ws_handler, WS_HOST, WS_PORT,
        ssl=ssl_ctx,
        ping_interval=20,
        ping_timeout=10,
        max_size=2**20,
        compression=None
    )
    proto = "WSS" if ssl_ctx else "WS"
    log.info("%s server on %s:%d", proto, WS_HOST, WS_PORT)
    return server


async def main():
    init_db()
    log_event("SERVER_START", f"TCP:{TCP_PORT}  WS:{WS_PORT}")
    tcp = await start_tcp_server()
    ws  = await start_ws_server()
    log.info("WeatherCore server running. Ctrl+C to stop.")
    async with tcp, ws:
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Server stopped.")
