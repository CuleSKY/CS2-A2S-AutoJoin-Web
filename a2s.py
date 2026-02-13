from __future__ import annotations

import asyncio
import socket
import struct
import time
from dataclasses import dataclass
from typing import Optional

A2S_HEADER = b"\xFF\xFF\xFF\xFF"
A2S_INFO_QUERY = b"TSource Engine Query\x00"
S2A_INFO = 0x49
S2C_CHALLENGE = 0x41
MULTI_PACKET_HEADER = b"\xFE\xFF\xFF\xFF"
MAX_PACKET_SIZE = 1400


@dataclass(slots=True)
class A2SInfoResult:
    ok: bool
    players: Optional[int] = None
    max_players: Optional[int] = None
    error: Optional[str] = None


@dataclass(slots=True)
class ChallengeEntry:
    challenge: int
    updated_at: float


class A2SInfoClient:
    def __init__(self, timeout_s: float = 1.0, challenge_ttl_s: float = 300.0) -> None:
        self.timeout_s = timeout_s
        self.challenge_ttl_s = challenge_ttl_s
        self._challenge_cache: dict[tuple[str, int], ChallengeEntry] = {}
        self._sockets: dict[tuple[str, int], socket.socket] = {}
        self._locks: dict[tuple[str, int], asyncio.Lock] = {}
        self._closed = False

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for sock in self._sockets.values():
            sock.close()
        self._sockets.clear()
        self._locks.clear()
        self._challenge_cache.clear()

    async def query_info(self, host: str, port: int) -> A2SInfoResult:
        if self._closed:
            raise RuntimeError("A2SInfoClient is closed")

        key = (host, port)
        lock = self._locks.setdefault(key, asyncio.Lock())
        async with lock:
            challenge = self._get_cached_challenge(key)
            packet = self._build_info_packet(challenge)

            data = await self._send_and_recv(key, packet)
            parsed = self._parse_packet_header(data)
            if parsed["type"] == "challenge":
                new_challenge = parsed["challenge"]
                self._set_challenge(key, new_challenge)

                # One retry max per query round: total <= 2 UDP packets.
                retry_packet = self._build_info_packet(new_challenge)
                retry_data = await self._send_and_recv(key, retry_packet)
                retry_parsed = self._parse_packet_header(retry_data)
                if retry_parsed["type"] == "challenge":
                    self._set_challenge(key, retry_parsed["challenge"])
                    return A2SInfoResult(ok=False, error="challenge_loop")
                if retry_parsed["type"] != "info":
                    return A2SInfoResult(ok=False, error="unexpected_response")
                try:
                    players, max_players = self._parse_info(retry_data)
                except ValueError as exc:
                    return A2SInfoResult(ok=False, error=str(exc))
                return A2SInfoResult(ok=True, players=players, max_players=max_players)

            if parsed["type"] != "info":
                return A2SInfoResult(ok=False, error="unexpected_response")

            try:
                players, max_players = self._parse_info(data)
            except ValueError as exc:
                return A2SInfoResult(ok=False, error=str(exc))
            return A2SInfoResult(ok=True, players=players, max_players=max_players)

    def _get_cached_challenge(self, key: tuple[str, int]) -> Optional[int]:
        entry = self._challenge_cache.get(key)
        if not entry:
            return None
        if (time.monotonic() - entry.updated_at) > self.challenge_ttl_s:
            self._challenge_cache.pop(key, None)
            return None
        return entry.challenge

    def _set_challenge(self, key: tuple[str, int], challenge: int) -> None:
        self._challenge_cache[key] = ChallengeEntry(challenge=challenge, updated_at=time.monotonic())

    def _get_socket(self, key: tuple[str, int]) -> socket.socket:
        sock = self._sockets.get(key)
        if sock is not None:
            return sock

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setblocking(False)
        self._sockets[key] = sock
        return sock

    async def _send_and_recv(self, key: tuple[str, int], packet: bytes) -> bytes:
        host, port = key
        sock = self._get_socket(key)
        loop = asyncio.get_running_loop()

        await loop.sock_sendto(sock, packet, (host, port))

        deadline = loop.time() + self.timeout_s
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise asyncio.TimeoutError("A2S_INFO timeout")
            data, addr = await asyncio.wait_for(loop.sock_recvfrom(sock, MAX_PACKET_SIZE), timeout=remaining)
            if addr[0] == host and addr[1] == port:
                return data

    @staticmethod
    def _build_info_packet(challenge: Optional[int]) -> bytes:
        payload = A2S_HEADER + A2S_INFO_QUERY
        if challenge is not None:
            payload += struct.pack("<i", challenge)
        return payload

    @staticmethod
    def _parse_packet_header(data: bytes) -> dict[str, int | str]:
        if len(data) < 5:
            return {"type": "bad"}
        if data[:4] == MULTI_PACKET_HEADER:
            return {"type": "multipart"}
        if data[:4] != A2S_HEADER:
            return {"type": "bad"}

        response_type = data[4]
        if response_type == S2C_CHALLENGE:
            if len(data) < 9:
                return {"type": "bad"}
            challenge = struct.unpack_from("<i", data, 5)[0]
            return {"type": "challenge", "challenge": challenge}
        if response_type == S2A_INFO:
            return {"type": "info"}
        return {"type": "unknown"}

    @staticmethod
    def _parse_info(data: bytes) -> tuple[int, int]:
        if len(data) < 7:
            raise ValueError("short_info_packet")
        if data[:4] != A2S_HEADER or data[4] != S2A_INFO:
            raise ValueError("invalid_info_header")

        offset = 5
        if offset >= len(data):
            raise ValueError("missing_protocol")
        offset += 1  # protocol byte

        # name, map, folder, game
        for _ in range(4):
            _, offset = A2SInfoClient._read_cstring(data, offset)

        if offset + 2 + 1 + 1 > len(data):
            raise ValueError("truncated_player_fields")

        offset += 2  # app id (int16)
        players = data[offset]
        offset += 1
        max_players = data[offset]
        return players, max_players

    @staticmethod
    def _read_cstring(data: bytes, offset: int) -> tuple[str, int]:
        if offset >= len(data):
            raise ValueError("truncated_cstring")
        end = data.find(b"\x00", offset)
        if end == -1:
            raise ValueError("unterminated_cstring")
        value = data[offset:end].decode("latin-1", errors="ignore")
        return value, end + 1
