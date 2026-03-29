"""
weather_fetcher.py  —  WeatherAPI Poller → TCP Sender
======================================================
Polls WeatherAPI.com every FETCH_INTERVAL seconds, formats the response,
and sends it to the TCP server using the 4-byte length-prefix protocol.

Applications Required:
  - Python 3.8+
  - pip install requests

Run:
  python weather_fetcher/weather_fetcher.py
"""

import socket
import json
import time
import struct
import logging
import sys
import os

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    WEATHER_API_KEY, WEATHER_LOCATION, FETCH_INTERVAL,
    TCP_HOST, TCP_PORT
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [FETCHER] %(message)s"
)
log = logging.getLogger("WeatherFetcher")

WEATHERAPI_URL = "http://api.weatherapi.com/v1/current.json"


# ── Socket Configuration ───────────────────────────────────────────────────────
def configure_socket(sock: socket.socket):
    """
    TCP_NODELAY  – send each reading immediately, no Nagle buffering.
    SO_KEEPALIVE – keep connection alive between polls.
    SO_SNDBUF    – 32 KB send buffer (we only send, not receive much).
    SO_RCVBUF    – 32 KB for ACKs.
    """
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY,  1)
    sock.setsockopt(socket.SOL_SOCKET,  socket.SO_KEEPALIVE, 1)
    sock.setsockopt(socket.SOL_SOCKET,  socket.SO_SNDBUF,    32768)
    sock.setsockopt(socket.SOL_SOCKET,  socket.SO_RCVBUF,    32768)
    sock.settimeout(15)


# ── WeatherAPI Fetch ───────────────────────────────────────────────────────────
def fetch_weather() -> dict | None:
    """
    Call WeatherAPI.com current weather endpoint.
    Returns a normalised dict or None on error.
    """
    if WEATHER_API_KEY == "YOUR_API_KEY_HERE":
        log.error("API key not set! Edit config.py and add your WeatherAPI key.")
        return None

    try:
        resp = requests.get(
            WEATHERAPI_URL,
            params={"key": WEATHER_API_KEY, "q": WEATHER_LOCATION, "aqi": "no"},
            timeout=10
        )
        resp.raise_for_status()
        data = resp.json()

        loc  = data["location"]
        cur  = data["current"]

        reading = {
            # Identity
            "sensor_id":    f"API-{loc['name'].upper()}",
            "timestamp":    cur["last_updated"].replace(" ", "T") + ":00Z",

            # Core metrics
            "temperature":  cur["temp_c"],
            "humidity":     cur["humidity"],
            "pressure":     cur["pressure_mb"],

            # Extended WeatherAPI fields
            "feels_like":   cur["feelslike_c"],
            "wind_kph":     cur["wind_kph"],
            "wind_dir":     cur["wind_dir"],
            "visibility":   cur["vis_km"],
            "uv_index":     cur["uv"],
            "condition":    cur["condition"]["text"],
            "condition_icon": "https:" + cur["condition"]["icon"],
            "cloud_pct":    cur["cloud"],
            "precip_mm":    cur["precip_mm"],
            "is_day":       bool(cur["is_day"]),

            # Location
            "city":         loc["name"],
            "region":       loc["region"],
            "country":      loc["country"],
            "lat":          loc["lat"],
            "lon":          loc["lon"],
            "local_time":   loc["localtime"],
        }
        log.info("Fetched: %s  T=%.1f°C  H=%d%%  P=%.1fhPa  [%s]",
                 loc["name"], reading["temperature"],
                 reading["humidity"], reading["pressure"],
                 reading["condition"])
        return reading

    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 401:
            log.error("Invalid API key — check WEATHER_API_KEY in config.py")
        elif e.response.status_code == 400:
            log.error("Bad location '%s' — check WEATHER_LOCATION in config.py", WEATHER_LOCATION)
        else:
            log.error("HTTP error: %s", e)
    except requests.exceptions.ConnectionError:
        log.error("No internet connection — cannot reach WeatherAPI.com")
    except requests.exceptions.Timeout:
        log.error("WeatherAPI request timed out")
    except Exception as e:
        log.exception("Unexpected fetch error: %s", e)
    return None


# ── TCP Send/Recv Helpers ─────────────────────────────────────────────────────
def send_framed(sock: socket.socket, data: dict) -> bool:
    """Send [4-byte length][JSON payload]. Uses sendall for partial-write safety."""
    payload = json.dumps(data).encode("utf-8")
    frame   = struct.pack("!I", len(payload)) + payload
    try:
        sock.sendall(frame)
        return True
    except OSError as e:
        log.error("Send failed: %s", e)
        return False


def recv_ack(sock: socket.socket) -> dict | None:
    """Read a length-framed ACK from server. Handles partial reads explicitly."""
    try:
        header = b""
        while len(header) < 4:
            chunk = sock.recv(4 - len(header))
            if not chunk:
                return None
            header += chunk
        msg_len = struct.unpack("!I", header)[0]
        body = b""
        while len(body) < msg_len:
            chunk = sock.recv(msg_len - len(body))
            if not chunk:
                return None
            body += chunk
        return json.loads(body.decode("utf-8"))
    except OSError:
        return None


# ── Main Loop ─────────────────────────────────────────────────────────────────
def run():
    log.info("WeatherAPI fetcher starting — location: %s, interval: %ds",
             WEATHER_LOCATION, FETCH_INTERVAL)

    while True:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        configure_socket(sock)

        try:
            log.info("Connecting to TCP server %s:%d …", TCP_HOST, TCP_PORT)
            sock.connect((TCP_HOST, TCP_PORT))
            log.info("Connected to server.")

            while True:
                reading = fetch_weather()
                if reading:
                    if not send_framed(sock, reading):
                        log.warning("Send failed — reconnecting.")
                        break
                    ack = recv_ack(sock)
                    if ack:
                        log.info("Server ACK: %s", ack.get("status"))
                    else:
                        log.warning("No ACK — server may be down.")
                        break
                else:
                    log.warning("No reading this cycle — skipping send.")

                time.sleep(FETCH_INTERVAL)

        except ConnectionRefusedError:
            log.error("Server not reachable at %s:%d", TCP_HOST, TCP_PORT)
        except OSError as e:
            log.error("Socket error: %s", e)
        finally:
            sock.close()

        log.info("Reconnecting in 5 seconds…")
        time.sleep(5)


if __name__ == "__main__":
    run()
