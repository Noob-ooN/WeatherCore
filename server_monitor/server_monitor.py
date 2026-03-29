"""
server_monitor.py  —  WeatherCore Server Monitor
=================================================
Connects to the WebSocket server and displays:
  - TCP fetcher connection status
  - Connected WebSocket clients
  - Connection event log
  - Live weather readings
  - DEBUG panel showing raw WS messages (helps diagnose issues)

Applications Required:
  - Python 3.8+
  - pip install websockets
  - tkinter (built into Python on Windows)

Run:
  python server_monitor/server_monitor.py
"""

import tkinter as tk
from tkinter import ttk, scrolledtext
import threading
import asyncio
import json
import queue
import sys
import os
import ssl
import traceback
from datetime import datetime

import websockets

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import WS_PORT, CERT_FILE, KEY_FILE, DEMO_USERNAME, DEMO_PASSWORD

SSL_ENABLED = os.path.exists(CERT_FILE) and os.path.exists(KEY_FILE)
WS_URL = f"{'wss' if SSL_ENABLED else 'ws'}://127.0.0.1:{WS_PORT}"

SSL_CONTEXT = None
if SSL_ENABLED:
    SSL_CONTEXT = ssl.SSLContext()
    SSL_CONTEXT.check_hostname = False
    SSL_CONTEXT.verify_mode = ssl.CERT_NONE

# ── Palette ───────────────────────────────────────────────────────────────────
BG      = "#0d1117"
SURFACE = "#161b22"
CARD    = "#1c2128"
BORDER  = "#30363d"
GREEN   = "#3fb950"
RED     = "#f85149"
YELLOW  = "#d29922"
BLUE    = "#58a6ff"
CYAN    = "#39d5ff"
TEXT    = "#e6edf3"
MUTED   = "#8b949e"
FS      = ("Consolas", 9)
FL      = ("Consolas", 13, "bold")


def _ts():
    return datetime.now().strftime("%H:%M:%S")


class ServerMonitor(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("WeatherCore — Server Monitor")
        self.geometry("1120x800")
        self.configure(bg=BG)

        # Thread-safe queue: background WS thread → main tkinter thread
        self.q = queue.Queue()

        self._build_ui()

        # Use a fresh event loop in a dedicated daemon thread.
        # asyncio.run() in a secondary thread is the most reliable approach
        # on Windows — it creates its own ProactorEventLoop automatically.
        t = threading.Thread(target=self._thread_entry, daemon=True)
        t.start()

        self._poll()   # start tkinter polling loop

    # ─── BUILD UI ─────────────────────────────────────────────────────────────
    def _build_ui(self):
        # Title bar
        hdr = tk.Frame(self, bg=BG, pady=8)
        hdr.pack(fill="x", padx=14)
        tk.Label(hdr, text="WEATHERCORE", font=("Consolas", 14, "bold"),
                 bg=BG, fg=CYAN).pack(side="left")
        tk.Label(hdr, text=" — SERVER MONITOR", font=("Consolas", 14),
                 bg=BG, fg=MUTED).pack(side="left")
        self.badge = tk.Label(hdr, text="● CONNECTING", font=FS,
                               bg=BG, fg=YELLOW)
        self.badge.pack(side="right")

        tk.Frame(self, bg=BORDER, height=1).pack(fill="x")

        # Stat cards
        cards_row = tk.Frame(self, bg=BG, pady=8)
        cards_row.pack(fill="x", padx=14)
        self.c_tcp   = self._card(cards_row, "TCP FETCHER",   "OFFLINE",  RED)
        self.c_ws    = self._card(cards_row, "WS CLIENTS",    "0",        BLUE)
        self.c_reads = self._card(cards_row, "READINGS",      "0",        GREEN)
        self.c_temp  = self._card(cards_row, "TEMPERATURE",   "--°C",     CYAN)
        self.c_cond  = self._card(cards_row, "CONDITION",     "--",       YELLOW)
        for c in (self.c_tcp, self.c_ws, self.c_reads, self.c_temp, self.c_cond):
            c.pack(side="left", padx=(0, 8))

        tk.Frame(self, bg=BORDER, height=1).pack(fill="x")

        # Middle section
        mid = tk.Frame(self, bg=BG)
        mid.pack(fill="both", expand=True, padx=14, pady=8)

        # Left: client table
        left = tk.Frame(mid, bg=CARD)
        left.pack(side="left", fill="both", expand=True, padx=(0, 8))
        tk.Label(left, text="CONNECTED WEBSOCKET CLIENTS",
                 font=FS, bg=CARD, fg=MUTED, anchor="w",
                 pady=5, padx=8).pack(fill="x")
        tk.Frame(left, bg=BORDER, height=1).pack(fill="x")

        style = ttk.Style()
        style.theme_use("clam")
        style.configure("SM.Treeview",
            background=CARD, foreground=TEXT, fieldbackground=CARD,
            font=FS, rowheight=24, borderwidth=0)
        style.configure("SM.Treeview.Heading",
            background=SURFACE, foreground=MUTED, font=FS, relief="flat")
        style.map("SM.Treeview", background=[("selected", BORDER)])

        cols = ("Address", "Connected At", "Msgs Sent")
        self.tree = ttk.Treeview(left, columns=cols, show="headings",
                                  height=8, style="SM.Treeview")
        for col, w in zip(cols, [210, 200, 110]):
            self.tree.heading(col, text=col)
            self.tree.column(col, width=w)
        self.tree.pack(fill="both", expand=True, padx=4, pady=4)

        # Right: weather detail
        right = tk.Frame(mid, bg=CARD, width=270)
        right.pack(side="right", fill="y")
        right.pack_propagate(False)

        tk.Label(right, text="LIVE WEATHER DETAIL",
                 font=FS, bg=CARD, fg=MUTED, anchor="w",
                 pady=5, padx=8).pack(fill="x")
        tk.Frame(right, bg=BORDER, height=1).pack(fill="x")

        self.dvars = {}
        for label, key in [
            ("City",       "city"),       ("Temp",      "temperature"),
            ("Feels Like", "feels_like"), ("Humidity",  "humidity"),
            ("Pressure",   "pressure"),   ("Wind",      "wind_kph"),
            ("Wind Dir",   "wind_dir"),   ("UV Index",  "uv_index"),
            ("Condition",  "condition"),  ("Updated",   "local_time"),
        ]:
            row = tk.Frame(right, bg=CARD)
            row.pack(fill="x", padx=10, pady=2)
            tk.Label(row, text=f"{label}:", font=FS, bg=CARD,
                     fg=MUTED, width=11, anchor="w").pack(side="left")
            v = tk.StringVar(value="—")
            self.dvars[key] = v
            tk.Label(row, textvariable=v, font=FS,
                     bg=CARD, fg=TEXT, anchor="w").pack(side="left")

        tk.Frame(right, bg=BORDER, height=1).pack(fill="x", pady=4)
        tk.Label(right, text="TCP PEER", font=FS, bg=CARD,
                 fg=MUTED, anchor="w", padx=8).pack(fill="x")
        prow = tk.Frame(right, bg=CARD)
        prow.pack(fill="x", padx=10, pady=2)
        tk.Label(prow, text="Peer:", font=FS, bg=CARD,
                 fg=MUTED, width=11, anchor="w").pack(side="left")
        self.tcp_peer = tk.StringVar(value="—")
        tk.Label(prow, textvariable=self.tcp_peer, font=FS,
                 bg=CARD, fg=GREEN, anchor="w").pack(side="left")

        # Bottom: event log + debug log
        tk.Frame(self, bg=BORDER, height=1).pack(fill="x")
        bot = tk.Frame(self, bg=BG)
        bot.pack(fill="both", expand=False, padx=14, pady=8)

        # Event log
        el = tk.Frame(bot, bg=BG)
        el.pack(side="left", fill="both", expand=True, padx=(0, 8))
        tk.Label(el, text="CONNECTION EVENT LOG", font=FS,
                 bg=BG, fg=MUTED, anchor="w").pack(fill="x")
        self.event_log = scrolledtext.ScrolledText(
            el, height=10, bg=SURFACE, fg=TEXT, font=FS,
            bd=0, relief="flat", state="disabled")
        self.event_log.pack(fill="both", expand=True)
        for tag, color in [
            ("TCP_CONNECT", GREEN), ("TCP_DISCONNECT", RED),
            ("TCP_TIMEOUT", YELLOW), ("TCP_ERROR", RED),
            ("WS_CONNECT", BLUE), ("WS_DISCONNECT", MUTED),
            ("WS_AUTH_OK", GREEN), ("WS_AUTH_FAIL", RED),
            ("SERVER_START", CYAN), ("default", TEXT),
        ]:
            self.event_log.tag_config(tag, foreground=color)

        # Debug log
        dl = tk.Frame(bot, bg=BG)
        dl.pack(side="right", fill="both", expand=True)
        tk.Label(dl, text="DEBUG — WS CONNECTION TRACE", font=FS,
                 bg=BG, fg=MUTED, anchor="w").pack(fill="x")
        self.debug_log = scrolledtext.ScrolledText(
            dl, height=10, bg=SURFACE, fg=MUTED, font=FS,
            bd=0, relief="flat", state="disabled")
        self.debug_log.pack(fill="both", expand=True)

    def _card(self, parent, label, value, color):
        f = tk.Frame(parent, bg=CARD, padx=14, pady=10, width=175)
        f.pack_propagate(False)
        tk.Label(f, text=label, font=("Consolas", 8),
                 bg=CARD, fg=MUTED).pack(anchor="w")
        lbl = tk.Label(f, text=value, font=FL, bg=CARD, fg=color)
        lbl.pack(anchor="w")
        f._lbl = lbl
        return f

    def _set_card(self, card, text, color=None):
        card._lbl.config(text=text)
        if color:
            card._lbl.config(fg=color)

    # ─── BACKGROUND THREAD ENTRY ──────────────────────────────────────────────
    def _thread_entry(self):
        """
        Entry point for the daemon thread.
        asyncio.run() creates a brand-new event loop — the safest approach on
        Windows because it automatically uses ProactorEventLoop which is
        required for network I/O on Windows with Python 3.8+.
        """
        asyncio.run(self._ws_supervisor())

    async def _ws_supervisor(self):
        """Outer retry loop — reconnects on any failure."""
        while True:
            self._dbg(f"Connecting to {WS_URL} …")
            self.q.put(("badge", ("CONNECTING", YELLOW)))
            try:
                await self._session()
            except Exception:
                self._dbg(f"Exception:\n{traceback.format_exc()}")
            self.q.put(("badge", ("DISCONNECTED", RED)))
            self._dbg("Waiting 4s before reconnect …")
            await asyncio.sleep(4)

    async def _session(self):
        """
        One complete WebSocket session:
          1. Connect
          2. Login and wait for auth_ok
          3. Poll + receive in a single coroutine (no create_task needed)
        """
        async with websockets.connect(
            WS_URL,
            ping_interval=20,
            ping_timeout=10,
            open_timeout=10,
            ssl=SSL_CONTEXT if SSL_ENABLED else None,
        ) as ws:
            self._dbg("Socket open")

            # ── 1. Send login ─────────────────────────────────────────────────
            login_msg = json.dumps({
                "type": "login",
                "username": DEMO_USERNAME,
                "password": DEMO_PASSWORD,
            })
            await ws.send(login_msg)
            self._dbg("Login sent")

            # ── 2. Read until auth_ok ─────────────────────────────────────────
            # Server sends: auth_ok → (broadcast_status to others) → history → server_status
            # auth_ok is always the very first message to THIS client.
            authed = False
            for i in range(10):
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=12)
                except asyncio.TimeoutError:
                    self._dbg(f"Timeout on recv #{i} waiting for auth_ok")
                    return

                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    self._dbg(f"Non-JSON recv #{i}: {raw[:60]}")
                    continue

                mtype = msg.get("type", "UNKNOWN")
                self._dbg(f"Pre-auth recv #{i}: type={mtype}")

                if mtype == "auth_ok":
                    authed = True
                    break
                elif mtype == "error":
                    self._dbg(f"Auth error from server: {msg.get('error')}")
                    self.q.put(("badge", ("AUTH FAILED", RED)))
                    return
                else:
                    # Anything else (history, server_status) — process normally
                    self.q.put(("msg", msg))

            if not authed:
                self._dbg("Never got auth_ok — aborting session")
                return

            self._dbg("Authenticated ✓")
            self.q.put(("badge", ("CONNECTED", GREEN)))

            # ── 3. Request initial snapshot ───────────────────────────────────
            await ws.send(json.dumps({"type": "get_status"}))
            await ws.send(json.dumps({"type": "get_log"}))

            # ── 4. Single loop: receive with timeout, poll when idle ──────────
            # Using a single coroutine with wait_for timeout avoids the need
            # for create_task / gather entirely — simpler and more portable.
            POLL_SECS = 4
            poll_n    = 0

            while True:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=POLL_SECS)
                except asyncio.TimeoutError:
                    # No data arrived — time to send poll requests
                    poll_n += 1
                    self._dbg(f"Idle poll #{poll_n} — requesting status + log")
                    try:
                        await ws.send(json.dumps({"type": "get_status"}))
                        await ws.send(json.dumps({"type": "get_log"}))
                    except websockets.exceptions.ConnectionClosed:
                        self._dbg("Connection closed during poll send")
                        return
                    continue
                except websockets.exceptions.ConnectionClosed as e:
                    self._dbg(f"Connection closed: {e}")
                    return

                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    self._dbg(f"Non-JSON message: {raw[:60]}")
                    continue

                mtype = msg.get("type", "UNKNOWN")
                self._dbg(f"Received: type={mtype}")
                self.q.put(("msg", msg))

    # ─── HELPERS ──────────────────────────────────────────────────────────────
    def _dbg(self, text: str):
        """Queue a debug line from any thread."""
        self.q.put(("debug", f"[{_ts()}] {text}"))

    # ─── MAIN-THREAD POLL ─────────────────────────────────────────────────────
    def _poll(self):
        try:
            while not self.q.empty():
                item = self.q.get_nowait()
                kind = item[0]

                if kind == "badge":
                    text, color = item[1]
                    self.badge.config(text=f"● {text}", fg=color)

                elif kind == "debug":
                    self._write_debug(item[1])

                elif kind == "msg":
                    self._handle_msg(item[1])

        except Exception:
            pass
        self.after(250, self._poll)

    # ─── MESSAGE HANDLER ──────────────────────────────────────────────────────
    def _handle_msg(self, msg: dict):
        t = msg.get("type")

        if t == "server_status":
            fc = msg.get("fetcher_connected", False)
            self._set_card(self.c_tcp,
                           "ONLINE" if fc else "OFFLINE",
                           GREEN if fc else RED)
            self.tcp_peer.set(msg.get("fetcher_peer") or "—")
            self._set_card(self.c_ws,    str(msg.get("ws_client_count", 0)), BLUE)
            self._set_card(self.c_reads, str(msg.get("reading_count", 0)),   GREEN)
            self._apply_weather(msg.get("latest") or {})
            self._refresh_client_list(msg.get("ws_clients", []))

        elif t == "reading":
            self._apply_weather(msg)

        elif t == "conn_log":
            self._refresh_event_log(msg.get("data", []))

        elif t == "history":
            rows = msg.get("data", [])
            if rows:
                self._apply_weather(rows[-1])

    def _apply_weather(self, r: dict):
        if not r:
            return
        t = r.get("temperature")
        if t is not None:
            self._set_card(self.c_temp, f"{t:.1f}°C", CYAN)
        cond = r.get("condition")
        if cond:
            self._set_card(self.c_cond, cond[:18], YELLOW)
        for key, var in self.dvars.items():
            val = r.get(key, "—")
            if isinstance(val, float):
                val = f"{val:.1f}"
            var.set(str(val) if val is not None else "—")

    def _refresh_client_list(self, clients: list):
        self.tree.delete(*self.tree.get_children())
        for client in clients:
            connected_at = client.get("connected_at", "")
            if "T" in connected_at:
                connected_at = connected_at.replace("T", " ")[:19]
            self.tree.insert("", "end", values=(
                client.get("address", "—"),
                connected_at,
                str(client.get("msgs_sent", 0)),
            ))

    def _refresh_event_log(self, entries: list):
        self.event_log.config(state="normal")
        self.event_log.delete("1.0", "end")
        for e in entries:
            ts     = e.get("ts", "")[:19].replace("T", " ")
            kind   = e.get("kind", "")
            detail = e.get("detail", "")
            tag    = kind if kind in (
                "TCP_CONNECT", "TCP_DISCONNECT", "TCP_TIMEOUT", "TCP_ERROR",
                "WS_CONNECT", "WS_DISCONNECT", "WS_AUTH_OK", "WS_AUTH_FAIL",
                "SERVER_START",
            ) else "default"
            self.event_log.insert("end",
                f"  {ts}  [{kind:<16}]  {detail}\n", tag)
        self.event_log.config(state="disabled")

    def _write_debug(self, text: str):
        self.debug_log.config(state="normal")
        self.debug_log.insert("end", text + "\n")
        self.debug_log.see("end")
        # Keep at most 400 lines
        total = int(self.debug_log.index("end-1c").split(".")[0])
        if total > 400:
            self.debug_log.delete("1.0", f"{total - 400}.0")
        self.debug_log.config(state="disabled")


if __name__ == "__main__":
    app = ServerMonitor()
    app.mainloop()