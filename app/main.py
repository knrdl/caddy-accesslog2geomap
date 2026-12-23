#!/usr/bin/env python3
"""Access log to geomap backend.

Parses Caddy JSON access logs, geocodes client IPs using MaxMind GeoLite2,
aggregates connections by (lon, lat, domain), and serves:

  GET /            -> index.html (static frontend)
  GET /api/events  -> SSE stream: progress events during the initial parse,
                      then a full snapshot, then delta updates on log changes

The server does zero work until the first SSE request: GeoIP database
loading, DNS resolution, and log parsing all happen lazily on first
client connection.

Configuration via environment variables:
  LOG_FILE          Path to the Caddy JSON access log (default: /logs/access.log)
  GEOIP_DIR         Directory containing GeoLite2 .mmdb files (default: /data)
  WWW_DIR           Directory containing static frontend files (default: /www)
  SERVER_DOMAIN_NAME  DNS name of this server; resolved and geocoded for the map marker
  POLL_INTERVAL     Seconds between log file checks (default: 2.0)
  HTTP_PORT         Port to listen on (default: 8080)
"""

import asyncio
import json
import logging
import os
import socket
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Optional

import geoip2.database
from aiohttp import web

LOG_FILE = Path(os.getenv("LOG_FILE", "/logs/access.log"))
GEOIP_DIR = Path(os.getenv("GEOIP_DIR", "/geoip"))
WWW_DIR = Path(os.getenv("WWW_DIR", "/www"))
SERVER_DOMAIN_NAME = os.getenv("SERVER_DOMAIN_NAME", "")
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "2.0"))
HTTP_PORT = int(os.getenv("HTTP_PORT", "8080"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("accesslog2geomap")


class GeoIPReader:
    """MaxMind GeoLite2 City lookup with a simple cache."""

    def __init__(self, data_dir: Path, cache_size: int = 10000):
        db_path = data_dir / "GeoLite2-City.mmdb"
        if not db_path.exists():
            raise FileNotFoundError(f"GeoIP database not found: {db_path}")
        self._reader = geoip2.database.Reader(str(db_path))
        self._cache: dict[str, Optional[tuple[float, float, Optional[str], Optional[int]]]] = {}
        self._cache_size = cache_size
        log.info("Loaded GeoIP database: %s", db_path)

    def lookup(self, ip: str) -> Optional[tuple[float, float, Optional[str], Optional[int]]]:
        """Return (lon, lat, name, accuracy_radius_km) for an IP, or None if unknown. Cached."""
        if ip in self._cache:
            return self._cache[ip]
        result = None
        try:
            r = self._reader.city(ip)
            if r.location.latitude is not None and r.location.longitude is not None:
                # Most specific first: city, then smallest subdivision, then country
                name = None
                for record in (r.city, r.subdivisions.most_specific, r.country):
                    if record and record.name:
                        name = record.name
                        break
                result = (
                    float(r.location.longitude),
                    float(r.location.latitude),
                    name,
                    r.location.accuracy_radius,
                )
        except Exception:
            pass  # unknown, private, or invalid IP
        if len(self._cache) >= self._cache_size:
            self._cache.clear()
        self._cache[ip] = result
        return result

    def clear_cache(self) -> None:
        """Drop all cached IP lookups (called when no SSE clients remain)."""
        if self._cache:
            log.info("Clearing GeoIP cache (%d entries)", len(self._cache))
            self._cache.clear()


def parse_log_line(line: str) -> Optional[dict]:
    """Parse a Caddy JSON log line. Returns None on failure."""
    try:
        entry = json.loads(line)
    except json.JSONDecodeError:
        return None
    if entry.get("msg") != "handled request":
        return None
    req = entry.get("request", {})
    client_ip = req.get("client_ip") or req.get("remote_ip")
    host = req.get("host", "")
    if not client_ip or not host:
        return None
    return {
        "client_ip": client_ip,
        "host": host,
        "status": entry.get("status", 0),
        "ts": entry.get("ts"),
    }


class ConnectionAggregator:
    """Aggregates requests by (lon, lat, domain) with success/failed counts.

    Success = 2xx or 304 (Not Modified), failed = everything else. Also tracks
    log-wide first_ts/last_ts/count. No locks needed: these methods never
    await, so they are atomic on the single-threaded loop.
    """

    def __init__(self, geoip: GeoIPReader, server_lon: float, server_lat: float):
        self._geoip = geoip
        self._server_lon = server_lon
        self._server_lat = server_lat
        self._counts: dict[tuple[float, float, str], list[int]] = defaultdict(lambda: [0, 0])
        self._cities: dict[tuple[float, float], tuple[str, Optional[int]]] = {}
        self._first_ts: Optional[float] = None
        self._last_ts: Optional[float] = None
        self._count = 0

    def add_entry(self, entry: dict) -> Optional[list]:
        """Count one log entry. Returns a delta row
        [lon, lat, domain, success, failed, city, radius] if the client IP
        geocoded, else None. count/first_ts/last_ts are tracked either way."""
        self._count += 1
        ts = entry.get("ts")
        if ts is not None:
            if self._first_ts is None or ts < self._first_ts:
                self._first_ts = ts
            if self._last_ts is None or ts > self._last_ts:
                self._last_ts = ts
        coords = self._geoip.lookup(entry["client_ip"])
        if coords is None:
            return None
        lon, lat = round(coords[0], 2), round(coords[1], 2)
        ckey = (lon, lat)
        if coords[2] is not None and ckey not in self._cities:
            self._cities[ckey] = (coords[2], coords[3])
        key = (lon, lat, entry["host"])
        ok = 200 <= entry["status"] < 300 or entry["status"] == 304
        if ok:
            self._counts[key][0] += 1
        else:
            self._counts[key][1] += 1
        city = self._cities.get(ckey)
        return [
            lon, lat, entry["host"], 1 if ok else 0, 0 if ok else 1,
            city[0] if city else None,
            city[1] if city else None,
        ]

    @property
    def first_ts(self) -> Optional[float]:
        return self._first_ts

    @property
    def last_ts(self) -> Optional[float]:
        return self._last_ts

    def clear(self) -> None:
        self._counts.clear()
        self._cities.clear()
        self._first_ts = None
        self._last_ts = None
        self._count = 0

    def snapshot(self) -> dict:
        connections = []
        for (lon, lat, domain), c in sorted(self._counts.items()):
            city = self._cities.get((lon, lat))
            connections.append([
                lon, lat, domain, c[0], c[1],
                city[0] if city else None,
                city[1] if city else None,
            ])
        return {
            "server": [self._server_lon, self._server_lat],
            "connections": connections,
            "first_ts": self._first_ts,
            "last_ts": self._last_ts,
            "count": self._count,
        }


def count_lines(path: Path) -> int:
    count = 0
    with open(path, "rb") as f:
        while chunk := f.read(1024 * 1024):
            count += chunk.count(b"\n")
    return count


class LogWatcher:
    """Tails the access log, feeding new lines to the aggregator.

    The first poll does a full parse with progress callbacks and ends with a
    snapshot broadcast; later polls broadcast one delta per poll. Progress
    is skipped for small files. After log rotation a fresh snapshot is sent,
    since clients' locally aggregated state no longer matches.
    """

    PROGRESS_MIN_LINES = 200  # below this, skip progress events

    def __init__(
        self,
        log_file: Path,
        aggregator: ConnectionAggregator,
        on_snapshot: Callable[[], None],
        on_delta: Callable[[list, int], None],
        on_progress: Callable[[int, int], None],
        initial_parse_done: asyncio.Event,
    ):
        self._log_file = log_file
        self._aggregator = aggregator
        self._on_snapshot = on_snapshot
        self._on_delta = on_delta
        self._on_progress = on_progress
        self._initial_parse_done = initial_parse_done
        self._offset = 0
        self._running = False

    async def run(self) -> None:
        self._running = True
        log.info("Watching log file: %s", self._log_file)
        while self._running:
            try:
                await self._poll()
            except Exception as e:
                log.error("Error polling log file: %s", e)
            await asyncio.sleep(POLL_INTERVAL)

    async def _poll(self) -> None:
        initial = not self._initial_parse_done.is_set()

        if not self._log_file.exists():
            # Still finish the initial parse so clients get a snapshot
            # instead of hanging on the spinner.
            if initial:
                self._initial_parse_done.set()
                self._on_snapshot()
            return

        size = self._log_file.stat().st_size
        rotated = False
        if size < self._offset:
            # Log rotated: clear counts so re-read lines aren't double-counted.
            log.info("Log rotated, reloading from start")
            self._aggregator.clear()
            self._offset = 0
            rotated = True

        total = count_lines(self._log_file) if initial else 0
        report_progress = initial and total >= self.PROGRESS_MIN_LINES
        progress_every = total // 20 if report_progress else 0  # ~20 reports

        rows: list[list] = []
        count_delta = 0
        current = 0
        if size > self._offset:
            # Only complete (newline-terminated) lines are consumed; a
            # partial last line is re-read on the next poll.
            with open(self._log_file, "rb") as f:
                f.seek(self._offset)
                for raw in f:
                    if not raw.endswith(b"\n"):
                        break
                    self._offset += len(raw)
                    current += 1
                    entry = parse_log_line(raw.decode("utf-8", errors="replace"))
                    if entry:
                        count_delta += 1
                        row = self._aggregator.add_entry(entry)
                        if row is not None:
                            rows.append(row)
                    if report_progress and current % progress_every == 0:
                        self._on_progress(current, total)
                    # Yield periodically so SSE handler queues can drain.
                    if current % 500 == 0:
                        await asyncio.sleep(0)

        if initial:
            if report_progress:
                self._on_progress(current, total)
            self._initial_parse_done.set()
            log.info("Initial parse complete: %d lines.", current)
            self._on_snapshot()  # even if empty, so clients can render
        elif rotated:
            self._on_snapshot()  # full state after rotation, never a delta
        elif rows or count_delta:
            self._on_delta(rows, count_delta)

    def stop(self) -> None:
        self._running = False


class SSEBroadcaster:
    """Manages SSE client queues and broadcasts snapshots."""

    def __init__(self):
        self._queues: set[asyncio.Queue] = set()

    def add_client(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=50)
        self._queues.add(queue)
        log.info("SSE client connected (%d total)", len(self._queues))
        return queue

    def remove_client(self, queue: asyncio.Queue) -> None:
        self._queues.discard(queue)
        log.info("SSE client disconnected (%d total)", len(self._queues))

    @property
    def client_count(self) -> int:
        return len(self._queues)

    def broadcast(self, event: str, data: dict) -> None:
        """Send a named SSE event to all clients."""
        message = f"event: {event}\ndata: {json.dumps(data)}\n\n"
        for queue in list(self._queues):
            try:
                queue.put_nowait(message)
            except asyncio.QueueFull:
                log.warning("SSE client queue full, skipping")


async def _initialize(rt: dict) -> None:
    """Create GeoIP reader, aggregator and broadcaster exactly once.

    Blocking I/O (mmdb open, DNS) runs in an executor; the lock guards
    against concurrent first requests.
    """
    if rt["initialized"]:
        return
    async with rt["init_lock"]:
        if rt["initialized"]:
            return
        loop = asyncio.get_running_loop()
        geoip = await loop.run_in_executor(None, GeoIPReader, GEOIP_DIR)
        server_lon, server_lat = await loop.run_in_executor(
            None, resolve_server_coords, geoip, SERVER_DOMAIN_NAME
        )
        rt["aggregator"] = ConnectionAggregator(geoip, server_lon, server_lat)
        rt["broadcaster"] = SSEBroadcaster()
        rt["geoip"] = geoip
        rt["initialized"] = True
        log.info("Core state initialized (GeoIP, aggregator, broadcaster).")


def _start_watcher(rt: dict, aggregator: ConnectionAggregator, broadcaster: SSEBroadcaster) -> None:
    """Start the log watcher task on the first SSE connection."""
    if rt["watcher_task"] is not None:
        return
    initial_parse_done = asyncio.Event()
    rt["initial_parse_done"] = initial_parse_done

    def on_snapshot():
        broadcaster.broadcast("snapshot", aggregator.snapshot())

    def on_delta(entries: list, count_delta: int):
        broadcaster.broadcast("delta", {
            "entries": entries,
            "count": count_delta,
            "first_ts": aggregator.first_ts,
            "last_ts": aggregator.last_ts,
        })

    def on_progress(current: int, total: int):
        broadcaster.broadcast("progress", {"current": current, "total": total})

    watcher = LogWatcher(LOG_FILE, aggregator, on_snapshot, on_delta, on_progress, initial_parse_done)
    rt["watcher"] = watcher
    rt["watcher_task"] = asyncio.create_task(watcher.run())
    log.info("Log watcher started (first request).")


async def handle_events(request: web.Request) -> web.StreamResponse:
    """SSE endpoint. First connection triggers full initialization.

    Clients connecting during the initial parse receive `progress` events,
    then a `snapshot` when done. Clients connecting after the initial parse
    get an immediate `snapshot`, then `delta` updates as the log grows
    (a fresh `snapshot` after log rotation).
    """
    rt = request.app["runtime"]

    try:
        await _initialize(rt)
    except Exception as e:
        log.error("Initialization failed: %s", e)
        return web.Response(
            status=500,
            text=f"initialization failed: {e}\n",
            content_type="text/plain",
        )

    aggregator: ConnectionAggregator = rt["aggregator"]
    broadcaster: SSEBroadcaster = rt["broadcaster"]

    # no-transform stops compressing proxies (e.g. code-server /proxy/)
    # from holding small SSE frames in a gzip buffer.
    response = web.StreamResponse(headers={
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache, no-transform",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",
    })
    await response.prepare(request)

    # Register the client before starting the watcher so it misses no broadcast.
    queue = broadcaster.add_client()
    _start_watcher(rt, aggregator, broadcaster)

    # Immediate snapshot if the parse is done, then queued updates.
    try:
        if rt["initial_parse_done"].is_set():
            await response.write(f"event: snapshot\ndata: {json.dumps(aggregator.snapshot())}\n\n".encode())
        while True:
            try:
                msg = await asyncio.wait_for(queue.get(), timeout=30.0)
                await response.write(msg.encode())
            except asyncio.TimeoutError:
                await response.write(b": keepalive\n\n")
    except ConnectionResetError:
        pass
    finally:
        broadcaster.remove_client(queue)
        if broadcaster.client_count == 0:
            # Nobody is watching anymore: release the GeoIP lookup cache.
            # The aggregator keeps its counts so a reconnecting client
            # still gets the full snapshot.
            geoip = rt["geoip"]
            if geoip is not None:
                geoip.clear_cache()

    return response


def resolve_server_coords(geoip: GeoIPReader, domain: str) -> tuple[float, float]:
    """Resolve domain to IP, then geocode to (lon, lat)."""
    if not domain:
        raise RuntimeError("SERVER_DOMAIN_NAME is not set")
    try:
        ip = socket.gethostbyname(domain)
    except socket.gaierror as e:
        raise RuntimeError(f"Cannot resolve {domain}: {e}") from e
    coords = geoip.lookup(ip)
    if coords is None:
        raise RuntimeError(f"Cannot geocode server IP {ip}")
    log.info("Server %s -> %s -> %.4f, %.4f", domain, ip, coords[0], coords[1])
    return coords[0], coords[1]


async def on_cleanup(app: web.Application) -> None:
    rt = app["runtime"]
    if rt["watcher"]:
        rt["watcher"].stop()
    if rt["watcher_task"]:
        rt["watcher_task"].cancel()
        try:
            await rt["watcher_task"]
        except asyncio.CancelledError:
            pass


def main() -> None:
    app = web.Application()
    # Populated lazily on the first request.
    app["runtime"] = {
        "initialized": False,
        "aggregator": None,
        "broadcaster": None,
        "geoip": None,
        "watcher": None,
        "watcher_task": None,
        "initial_parse_done": None,
        "init_lock": asyncio.Lock(),
    }
    app.on_cleanup.append(on_cleanup)
    app.router.add_get("/", lambda r: web.FileResponse(WWW_DIR / "index.html"))
    app.router.add_get("/api/events", handle_events)
    app.router.add_static("/", WWW_DIR, show_index=False)

    log.info("Listening on :%d (log=%s, geoip=%s, domain=%s)",
             HTTP_PORT, LOG_FILE, GEOIP_DIR, SERVER_DOMAIN_NAME or "(not set)")
    web.run_app(app, host="0.0.0.0", port=HTTP_PORT, print=None)


if __name__ == "__main__":
    main()
