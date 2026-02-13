from __future__ import annotations

import asyncio
import ipaddress
import json
import os
import random
import socket
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from aiohttp import WSMsgType, web

from a2s import A2SInfoClient, A2SInfoResult
from rate_limit import SlidingWindowRateLimiter

MIN_START_PLAYERS = 45
MAX_START_PLAYERS = 65
DEFAULT_START_PLAYERS = 63


@dataclass(slots=True)
class Settings:
    port: int = 8080
    poll_min_ms: int = 120
    poll_max_ms: int = 333
    ws_push_hz: float = 3.0
    a2s_timeout_s: float = 1.0
    challenge_ttl_s: float = 300.0
    min_open_slots: int = 1
    abuse_toggle_limit: int = 12
    abuse_window_s: float = 5.0
    abuse_block_s: float = 60.0


@web.middleware
async def no_cache_middleware(
    request: web.Request, handler: web.Handler
) -> web.StreamResponse:
    response = await handler(request)
    if isinstance(response, web.StreamResponse):
        response.headers.setdefault("Cache-Control", "no-store")
        response.headers.setdefault("Pragma", "no-cache")
    return response


class WsClientSession:
    def __init__(self, ws: web.WebSocketResponse, settings: Settings) -> None:
        self.ws = ws
        self.settings = settings
        self.session_id = str(uuid.uuid4())
        self.current_connect: Optional[str] = None
        self.start_players = DEFAULT_START_PLAYERS
        self.trigger_count = 0
        self.push_attempt_count = 0
        self._send_lock = asyncio.Lock()
        self._last_push_at = 0.0
        self._has_sent_status = False
        self._last_seen_status: Optional[bool] = None

    async def send_error(self, message: str, reason: str) -> None:
        await self.send_json(
            {
                "code": "ERROR",
                "data": {
                    "message": message,
                    "reason": reason,
                },
            }
        )

    async def send_status(self, payload: dict[str, object]) -> bool:
        now = time.monotonic()
        status = bool(payload.get("status", False))
        prev_seen = self._last_seen_status
        self._last_seen_status = status

        immediate = prev_seen is False and status is True
        min_interval = 1.0 / max(self.settings.ws_push_hz, 0.1)
        should_push = (
            (not self._has_sent_status)
            or immediate
            or ((now - self._last_push_at) >= min_interval)
        )
        if not should_push:
            return True

        payload_to_send = dict(payload)
        payload_to_send["attemptCount"] = self.push_attempt_count + 1
        sent = await self.send_json({"code": "201", "data": payload_to_send})
        if sent:
            self.push_attempt_count += 1
            self._last_push_at = now
            self._has_sent_status = True
        return sent

    async def send_json(self, payload: dict[str, object]) -> bool:
        if self.ws.closed:
            return False
        async with self._send_lock:
            if self.ws.closed:
                return False
            try:
                await self.ws.send_json(payload)
            except Exception:
                return False
        return True

    def reset_push_state(self) -> None:
        self._last_push_at = 0.0
        self._has_sent_status = False
        self._last_seen_status = None
        self.push_attempt_count = 0


class ServerMonitor:
    def __init__(
        self,
        app: web.Application,
        connect_str: str,
        host: str,
        port: int,
    ) -> None:
        self.app = app
        self.connect_str = connect_str
        self.host = host
        self.port = port
        self.subscribers: set[WsClientSession] = set()
        self._task: Optional[asyncio.Task[None]] = None
        self._stop_event = asyncio.Event()
        self._in_flight = False
        self._consecutive_failures = 0

    def add_subscriber(self, session: WsClientSession) -> None:
        self.subscribers.add(session)

    def remove_subscriber(self, session: WsClientSession) -> None:
        self.subscribers.discard(session)

    async def start(self) -> None:
        if self._task and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run(), name=f"monitor:{self.connect_str}")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _run(self) -> None:
        settings: Settings = self.app["settings"]
        while not self._stop_event.is_set():
            if self.subscribers:
                await self._poll_once()

            jitter_s = random.uniform(settings.poll_min_ms, settings.poll_max_ms) / 1000.0
            interval_s = min(jitter_s * (2 ** self._consecutive_failures), 10.0)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval_s)
            except asyncio.TimeoutError:
                pass

    async def _poll_once(self) -> None:
        if self._in_flight:
            return
        self._in_flight = True
        try:
            result = await self._query_with_retry()
            payload = self._build_payload(result)
            await self._broadcast(payload)
        finally:
            self._in_flight = False

    async def _query_with_retry(self) -> A2SInfoResult:
        client: A2SInfoClient = self.app["a2s_client"]
        try:
            result = await client.query_info(self.host, self.port)
        except asyncio.TimeoutError:
            try:
                result = await client.query_info(self.host, self.port)
            except asyncio.TimeoutError:
                result = A2SInfoResult(ok=False, error="timeout")
            except Exception as exc:  # noqa: BLE001
                result = A2SInfoResult(ok=False, error=f"retry_error:{exc}")
        except Exception as exc:  # noqa: BLE001
            result = A2SInfoResult(ok=False, error=f"query_error:{exc}")

        if result.ok:
            self._consecutive_failures = 0
        else:
            self._consecutive_failures = min(self._consecutive_failures + 1, 20)
        return result

    def _build_payload(self, result: A2SInfoResult) -> dict[str, object]:
        if result.ok and result.players is not None and result.max_players is not None:
            players = int(result.players)
            max_players = int(result.max_players)
        else:
            players = -1
            max_players = -1

        return {
            "connectStr": self.connect_str,
            "players": players,
            "maxPlayers": max_players,
            "ts": int(time.time()),
        }

    def _status_for_session(self, session: WsClientSession, players: int, max_players: int) -> bool:
        settings: Settings = self.app["settings"]
        if not has_open_slot(players, max_players, settings.min_open_slots):
            return False
        return players < session.start_players

    async def _broadcast(self, payload: dict[str, object]) -> None:
        players = int(payload.get("players", -1))
        max_players = int(payload.get("maxPlayers", -1))
        dead: list[WsClientSession] = []
        for session in list(self.subscribers):
            session_payload = dict(payload)
            session_payload["status"] = self._status_for_session(session, players, max_players)
            sent = await session.send_status(session_payload)
            if sent is False:
                dead.append(session)
        for session in dead:
            self.subscribers.discard(session)


class MonitorManager:
    def __init__(self, app: web.Application) -> None:
        self.app = app
        self._monitors: dict[str, ServerMonitor] = {}
        self._lock = asyncio.Lock()

    async def subscribe(self, session: WsClientSession, connect_str: str, host: str, port: int) -> None:
        async with self._lock:
            monitor = self._monitors.get(connect_str)
            if monitor is None:
                monitor = ServerMonitor(self.app, connect_str, host, port)
                self._monitors[connect_str] = monitor
                await monitor.start()
            monitor.add_subscriber(session)
        session.current_connect = connect_str
        session.reset_push_state()

    async def unsubscribe(self, session: WsClientSession, connect_str: Optional[str] = None) -> None:
        target = connect_str or session.current_connect
        if not target:
            return

        async with self._lock:
            monitor = self._monitors.get(target)
            if monitor is not None:
                monitor.remove_subscriber(session)
                if not monitor.subscribers:
                    await monitor.stop()
                    self._monitors.pop(target, None)

        if session.current_connect == target:
            session.current_connect = None
            session.reset_push_state()

    async def shutdown(self) -> None:
        async with self._lock:
            monitors = list(self._monitors.values())
            self._monitors.clear()
        await asyncio.gather(*(monitor.stop() for monitor in monitors), return_exceptions=True)


def load_dotenv_file(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        raw = line.strip()
        if not raw or raw.startswith("#") or "=" not in raw:
            continue
        key, value = raw.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def load_settings() -> Settings:
    settings = Settings()

    settings.port = env_int("PORT", settings.port, min_value=1, max_value=65535)
    settings.poll_min_ms = env_int("POLL_MIN_MS", settings.poll_min_ms, min_value=50, max_value=60000)
    settings.poll_max_ms = env_int("POLL_MAX_MS", settings.poll_max_ms, min_value=50, max_value=60000)
    if settings.poll_min_ms > settings.poll_max_ms:
        settings.poll_min_ms, settings.poll_max_ms = settings.poll_max_ms, settings.poll_min_ms

    settings.ws_push_hz = env_float("WS_PUSH_HZ", settings.ws_push_hz, min_value=0.2, max_value=30.0)
    settings.a2s_timeout_s = env_float("A2S_TIMEOUT_S", settings.a2s_timeout_s, min_value=0.2, max_value=10.0)
    settings.challenge_ttl_s = env_float(
        "CHALLENGE_TTL_S", settings.challenge_ttl_s, min_value=1.0, max_value=3600.0
    )
    settings.min_open_slots = env_int("MIN_OPEN_SLOTS", settings.min_open_slots, min_value=1, max_value=64)
    settings.abuse_toggle_limit = env_int(
        "ABUSE_TOGGLE_LIMIT", settings.abuse_toggle_limit, min_value=2, max_value=1000
    )
    settings.abuse_window_s = env_float("ABUSE_WINDOW_S", settings.abuse_window_s, min_value=1.0, max_value=300.0)
    settings.abuse_block_s = env_float("ABUSE_BLOCK_S", settings.abuse_block_s, min_value=1.0, max_value=3600.0)

    return settings


def env_int(name: str, default: int, min_value: int, max_value: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return max(min_value, min(max_value, value))


def env_float(name: str, default: float, min_value: float, max_value: float) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return max(min_value, min(max_value, value))


def parse_connect_str(value: object) -> tuple[str, str, int]:
    if not isinstance(value, str):
        raise ValueError("connectStr must be string")
    raw = value.strip()
    lower_raw = raw.lower()
    if lower_raw.startswith("connect "):
        raw = raw.split(None, 1)[1].strip()

    parts = raw.rsplit(":", 1)
    if len(parts) != 2:
        raise ValueError("connectStr must be HOST:PORT")
    host_raw, port_raw = parts[0].strip(), parts[1].strip()
    if not host_raw or not port_raw:
        raise ValueError("connectStr must be HOST:PORT")

    try:
        port = int(port_raw)
    except ValueError as exc:
        raise ValueError("connectStr port invalid") from exc

    if not (1 <= port <= 65535):
        raise ValueError("connectStr port out of range")

    try:
        host_ip = ipaddress.ip_address(host_raw)
    except ValueError:
        host_ip = None

    if host_ip is not None:
        if host_ip.version != 4:
            raise ValueError("IPv6 not supported in this MVP")
        host = str(host_ip)
    else:
        host = host_raw.rstrip(".").lower()
        if not is_valid_hostname(host):
            raise ValueError("connectStr host invalid")

    connect_str = f"{host}:{port}"
    return connect_str, host, port


def is_valid_hostname(host: str) -> bool:
    if not host or len(host) > 253:
        return False

    labels = host.split(".")
    for label in labels:
        if not label or len(label) > 63:
            return False
        if label.startswith("-") or label.endswith("-"):
            return False
        if not all(ch.isalnum() or ch == "-" for ch in label):
            return False
    return True


async def resolve_udp_host(host: str, port: int) -> str:
    try:
        host_ip = ipaddress.ip_address(host)
    except ValueError:
        host_ip = None

    if host_ip is not None:
        if host_ip.version != 4:
            raise ValueError("IPv6 not supported in this MVP")
        return str(host_ip)

    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(
            host,
            port,
            family=socket.AF_INET,
            type=socket.SOCK_DGRAM,
            proto=socket.IPPROTO_UDP,
        )
    except OSError as exc:
        raise ValueError(f"DNS resolve failed: {host}") from exc

    if not infos:
        raise ValueError(f"DNS resolve failed: {host}")
    return str(infos[0][4][0])


def parse_start_players(value: object) -> int:
    if value is None:
        return DEFAULT_START_PLAYERS
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("startPlayers must be integer") from exc

    if not (MIN_START_PLAYERS <= number <= MAX_START_PLAYERS):
        raise ValueError(
            f"startPlayers out of range [{MIN_START_PLAYERS}, {MAX_START_PLAYERS}]"
        )
    return number


def has_open_slot(players: int, max_players: int, min_open_slots: int) -> bool:
    if players < 0 or max_players <= 0:
        return False
    return players <= (max_players - min_open_slots)


async def index_handler(request: web.Request) -> web.FileResponse:
    static_dir: Path = request.app["static_dir"]
    return web.FileResponse(static_dir / "index.html")


async def ws_handler(request: web.Request) -> web.WebSocketResponse:
    app = request.app
    settings: Settings = app["settings"]
    limiter: SlidingWindowRateLimiter = app["rate_limiter"]
    manager: MonitorManager = app["monitor_manager"]

    ws = web.WebSocketResponse(heartbeat=20.0, autoping=True)
    await ws.prepare(request)

    session = WsClientSession(ws, settings)
    app["sessions"][session.session_id] = session

    try:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                try:
                    payload = json.loads(msg.data)
                except json.JSONDecodeError:
                    await session.send_error("invalid JSON", "BAD_INPUT")
                    continue
                await handle_ws_message(app, session, limiter, manager, payload)
            elif msg.type == WSMsgType.ERROR:
                break
    finally:
        await manager.unsubscribe(session, session.current_connect)
        app["sessions"].pop(session.session_id, None)

    return ws


async def handle_ws_message(
    app: web.Application,
    session: WsClientSession,
    limiter: SlidingWindowRateLimiter,
    manager: MonitorManager,
    payload: object,
) -> None:
    if not isinstance(payload, dict):
        await session.send_error("payload must be object", "BAD_INPUT")
        return

    message_type = payload.get("type")
    data = payload.get("data") or {}
    if not isinstance(data, dict):
        await session.send_error("data must be object", "BAD_INPUT")
        return

    if message_type in {"100", "STOP_AUTO"}:
        if not limiter.allow_and_record(session.session_id):
            left = limiter.blocked_seconds_left(session.session_id)
            await session.send_error(f"too many toggles, blocked {left}s", "RATE_LIMIT")
            return

    if message_type == "100":
        mode = data.get("mode")
        if mode != "auto":
            await session.send_error("mode must be auto", "BAD_INPUT")
            return
        try:
            connect_str, host, port = parse_connect_str(data.get("connectStr"))
            start_players = parse_start_players(data.get("startPlayers"))
        except ValueError as exc:
            await session.send_error(str(exc), "BAD_INPUT")
            return

        try:
            resolved_host = await resolve_udp_host(host, port)
        except ValueError as exc:
            await session.send_error(str(exc), "BAD_INPUT")
            return

        session.start_players = start_players
        if session.current_connect and session.current_connect != connect_str:
            await manager.unsubscribe(session, session.current_connect)
        await manager.subscribe(session, connect_str, resolved_host, port)
        return

    if message_type == "STOP_AUTO":
        if "connectStr" in data:
            try:
                connect_str, _, _ = parse_connect_str(data.get("connectStr"))
            except ValueError as exc:
                await session.send_error(str(exc), "BAD_INPUT")
                return
        else:
            connect_str = session.current_connect

        if connect_str and session.current_connect == connect_str:
            await manager.unsubscribe(session, connect_str)
        return

    if message_type == "102":
        session.trigger_count += 1
        return

    await session.send_error("unsupported type", "BAD_INPUT")


async def on_cleanup(app: web.Application) -> None:
    manager: MonitorManager = app["monitor_manager"]
    await manager.shutdown()

    a2s_client: A2SInfoClient = app["a2s_client"]
    await a2s_client.close()

    for session in list(app["sessions"].values()):
        if not session.ws.closed:
            await session.ws.close()
    app["sessions"].clear()


def create_app() -> web.Application:
    load_dotenv_file(Path(".env"))
    settings = load_settings()

    app = web.Application(middlewares=[no_cache_middleware])
    app["settings"] = settings
    app["a2s_client"] = A2SInfoClient(
        timeout_s=settings.a2s_timeout_s,
        challenge_ttl_s=settings.challenge_ttl_s,
    )
    app["rate_limiter"] = SlidingWindowRateLimiter(
        limit=settings.abuse_toggle_limit,
        window_s=settings.abuse_window_s,
        block_s=settings.abuse_block_s,
    )
    app["monitor_manager"] = MonitorManager(app)
    app["sessions"] = {}

    static_dir = Path(__file__).resolve().parent / "static"
    app["static_dir"] = static_dir

    app.router.add_get("/", index_handler)
    app.router.add_get("/ws", ws_handler)
    app.router.add_static("/static", static_dir)

    app.on_cleanup.append(on_cleanup)
    return app


if __name__ == "__main__":
    application = create_app()
    cfg: Settings = application["settings"]
    web.run_app(application, host="0.0.0.0", port=cfg.port)
