#!/usr/bin/env python3
"""
Zero-dependency WebSocket Room Server for Online Tic-Tac-Toe (Godot 4.6).
Uses only Python 3 standard library (asyncio, hashlib, base64, struct, json, socket).
Supports:
  - HTTP GET / and /health for cloud health checks (Render, Railway, Fly.io)
  - RFC 6455 WebSocket upgrade on any path (ws:// or wss:// behind TLS proxy)
  - LAN UDP auto-discovery on port 8766 so phones on the same Wi-Fi find the PC automatically
  - 4-character room codes, authoritative game state, rematch voting, cleanup
"""

import asyncio
import base64
import hashlib
import json
import os
import random
import socket
import struct
from typing import Dict, List, Optional, Set

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"  # no confusing O/0/I/1
DISCOVERY_PORT = int(os.environ.get("DISCOVERY_PORT", "8766"))
DISCOVERY_MAGIC = b"TTT_DISCOVER"
WIN_LINES = [
    [0, 1, 2], [3, 4, 5], [6, 7, 8],
    [0, 3, 6], [1, 4, 7], [2, 5, 8],
    [0, 4, 8], [2, 4, 6],
]


class WSClient:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self.closed = False
        self.room_code: Optional[str] = None
        self.symbol: Optional[str] = None

    async def send_json(self, payload: dict) -> None:
        if self.closed:
            return
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        await self._send_frame(0x1, data)

    async def send_pong(self, data: bytes = b"") -> None:
        if not self.closed:
            await self._send_frame(0xA, data)

    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        header = bytearray([0x80 | opcode])
        n = len(payload)
        if n < 126:
            header.append(n)
        elif n < 65536:
            header.append(126)
            header.extend(struct.pack("!H", n))
        else:
            header.append(127)
            header.extend(struct.pack("!Q", n))
        try:
            self.writer.write(bytes(header) + payload)
            await self.writer.drain()
        except Exception:
            self.closed = True

    async def read_text(self) -> Optional[str]:
        """Reads one complete WebSocket message. Returns None on close/EOF."""
        fragments: List[bytes] = []
        while True:
            try:
                head = await self.reader.readexactly(2)
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                self.closed = True
                return None

            b1, b2 = head[0], head[1]
            fin = (b1 & 0x80) != 0
            opcode = b1 & 0x0F
            masked = (b2 & 0x80) != 0
            length = b2 & 0x7F

            try:
                if length == 126:
                    length = struct.unpack("!H", await self.reader.readexactly(2))[0]
                elif length == 127:
                    length = struct.unpack("!Q", await self.reader.readexactly(8))[0]
                if length > 65536:
                    self.closed = True
                    return None
                mask_key = await self.reader.readexactly(4) if masked else b""
                payload = await self.reader.readexactly(length) if length > 0 else b""
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                self.closed = True
                return None

            if masked:
                payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))

            if opcode == 0x8:  # close
                self.closed = True
                return None
            if opcode == 0x9:  # ping
                await self.send_pong(payload)
                continue
            if opcode == 0xA:  # pong
                continue

            fragments.append(payload)
            if fin:
                return b"".join(fragments).decode("utf-8", errors="replace")

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            try:
                self.writer.close()
            except Exception:
                pass


class Room:
    def __init__(self, code: str, host: WSClient):
        self.code = code
        self.players: Dict[str, WSClient] = {"X": host}
        self.board: List[str] = [""] * 9
        self.turn: str = "X"
        self.next_starter: str = "O"
        self.winner: str = ""
        self.win_line: List[int] = []
        self.scores: Dict[str, int] = {"X": 0, "O": 0, "draws": 0}
        self.rematch_votes: Set[str] = set()

    def state_payload(self, msg_type: str = "state", extra: Optional[dict] = None) -> dict:
        data = {
            "type": msg_type,
            "code": self.code,
            "board": self.board,
            "turn": self.turn,
            "winner": self.winner,
            "win_line": self.win_line,
            "scores": self.scores,
            "rematch_votes": len(self.rematch_votes),
        }
        if extra:
            data.update(extra)
        return data

    def reset_round(self) -> None:
        self.board = [""] * 9
        self.turn = self.next_starter
        self.next_starter = "O" if self.next_starter == "X" else "X"
        self.winner = ""
        self.win_line = []
        self.rematch_votes.clear()

    def check_outcome(self) -> None:
        for line in WIN_LINES:
            a = self.board[line[0]]
            if a and a == self.board[line[1]] and a == self.board[line[2]]:
                self.winner = a
                self.win_line = line
                self.scores[a] += 1
                return
        if "" not in self.board:
            self.winner = "DRAW"
            self.scores["draws"] += 1


rooms: Dict[str, Room] = {}


def generate_room_code() -> str:
    for _ in range(100):
        code = "".join(random.choice(CODE_ALPHABET) for _ in range(4))
        if code not in rooms:
            return code
    return "".join(random.choice(CODE_ALPHABET) for _ in range(5))


def get_lan_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


class DiscoveryProtocol(asyncio.DatagramProtocol):
    def __init__(self, ws_port: int):
        self.ws_port = ws_port
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr) -> None:
        if data.strip() == DISCOVERY_MAGIC and self.transport:
            reply = json.dumps({"service": "online-tictactoe", "port": self.ws_port}).encode("utf-8")
            self.transport.sendto(reply, addr)


async def broadcast_state(room: Room, msg_type: str = "state") -> None:
    for sym, client in list(room.players.items()):
        extra = {"your_symbol": sym} if msg_type == "game_start" else None
        await client.send_json(room.state_payload(msg_type=msg_type, extra=extra))


async def remove_from_room(client: WSClient, notify_opponent: bool = True) -> None:
    code = client.room_code
    if not code:
        return
    room = rooms.get(code)
    client.room_code = None
    sym = client.symbol
    client.symbol = None
    if not room:
        return

    if sym and room.players.get(sym) is client:
        del room.players[sym]

    if notify_opponent:
        for other in list(room.players.values()):
            other.room_code = None
            other.symbol = None
            await other.send_json({
                "type": "opponent_left",
                "message": "Соперник вышел из комнаты",
            })
    rooms.pop(code, None)
    print(f"[room] closed {code} (active rooms: {len(rooms)})", flush=True)


async def handle_ws_message(client: WSClient, raw: str) -> None:
    try:
        msg = json.loads(raw)
    except json.JSONDecodeError:
        return
    if not isinstance(msg, dict):
        return

    mtype = msg.get("type", "")

    if mtype == "ping":
        await client.send_json({"type": "pong"})
        return

    if mtype == "create_room":
        await remove_from_room(client, notify_opponent=True)
        code = generate_room_code()
        room = Room(code, client)
        rooms[code] = room
        client.room_code = code
        client.symbol = "X"
        print(f"[room] created {code} (active rooms: {len(rooms)})", flush=True)
        await client.send_json({"type": "room_created", "code": code, "symbol": "X"})
        return

    if mtype == "join_room":
        await remove_from_room(client, notify_opponent=True)
        code = str(msg.get("code", "")).strip().upper()
        room = rooms.get(code)
        if not room:
            await client.send_json({"type": "error", "message": f"Комната {code} не найдена"})
            return
        if len(room.players) >= 2:
            await client.send_json({"type": "error", "message": f"Комната {code} уже заполнена"})
            return
        room.players["O"] = client
        client.room_code = code
        client.symbol = "O"
        print(f"[room] {code} full — starting game", flush=True)
        await broadcast_state(room, msg_type="game_start")
        return

    if mtype == "leave":
        await remove_from_room(client, notify_opponent=True)
        return

    if mtype == "move":
        room = rooms.get(client.room_code or "")
        if not room or len(room.players) < 2:
            await client.send_json({"type": "error", "message": "Игра ещё не началась"})
            return
        if room.winner:
            return
        if client.symbol != room.turn:
            await client.send_json({"type": "error", "message": "Сейчас ход соперника"})
            return
        cell = msg.get("cell", -1)
        if not isinstance(cell, int) or cell < 0 or cell > 8 or room.board[cell] != "":
            await client.send_json({"type": "error", "message": "Недопустимый ход"})
            return
        room.board[cell] = client.symbol
        room.check_outcome()
        if not room.winner:
            room.turn = "O" if room.turn == "X" else "X"
        await broadcast_state(room, msg_type="state")
        return

    if mtype == "rematch":
        room = rooms.get(client.room_code or "")
        if not room or len(room.players) < 2 or not room.winner or not client.symbol:
            return
        room.rematch_votes.add(client.symbol)
        if len(room.rematch_votes) >= 2:
            room.reset_round()
        await broadcast_state(room, msg_type="state")
        return


async def handle_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        raw_req = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10.0)
    except Exception:
        writer.close()
        return

    lines = raw_req.decode("latin-1", errors="replace").split("\r\n")
    headers: Dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()

    # Plain HTTP health check (for Render / Railway / Fly.io / browser check)
    if headers.get("upgrade", "").lower() != "websocket":
        body = json.dumps({"status": "ok", "active_rooms": len(rooms)}).encode("utf-8")
        resp = (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: application/json\r\n"
            + f"Content-Length: {len(body)}\r\n".encode("ascii")
            + b"Connection: close\r\n\r\n"
            + body
        )
        writer.write(resp)
        await writer.drain()
        writer.close()
        return

    ws_key = headers.get("sec-websocket-key", "")
    if not ws_key:
        writer.write(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
        await writer.drain()
        writer.close()
        return

    accept = base64.b64encode(hashlib.sha1((ws_key + WS_GUID).encode("ascii")).digest()).decode("ascii")
    handshake = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
    ).encode("ascii")
    writer.write(handshake)
    await writer.drain()

    client = WSClient(reader, writer)
    try:
        while True:
            text = await client.read_text()
            if text is None:
                break
            await handle_ws_message(client, text)
    finally:
        await remove_from_room(client, notify_opponent=True)
        client.close()


async def main() -> None:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8765"))
    loop = asyncio.get_running_loop()

    server = await asyncio.start_server(handle_connection, host, port)
    lan_ip = get_lan_ip()
    print(f"Tic-Tac-Toe WebSocket server listening on ws://{host}:{port}", flush=True)
    print(f"LAN address for phones on same Wi-Fi: ws://{lan_ip}:{port}", flush=True)

    # Start LAN UDP auto-discovery responder (skip silently on cloud platforms where UDP is restricted)
    udp_transport = None
    if not os.environ.get("RENDER") and not os.environ.get("RAILWAY_ENVIRONMENT"):
        try:
            udp_transport, _ = await loop.create_datagram_endpoint(
                lambda: DiscoveryProtocol(port),
                local_addr=("0.0.0.0", DISCOVERY_PORT),
            )
            print(f"LAN auto-discovery active on UDP port {DISCOVERY_PORT}", flush=True)
        except Exception as e:
            print(f"[discovery] UDP disabled ({e})", flush=True)

    try:
        async with server:
            await server.serve_forever()
    finally:
        if udp_transport:
            udp_transport.close()


if __name__ == "__main__":
    asyncio.run(main())
