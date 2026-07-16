"""Public WebSocket relay for the Live Collab Blender add-on."""

import asyncio
import http
import json
import os
import re
from dataclasses import dataclass, field

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

ROOM_PATTERN = re.compile(r"^[A-Z0-9]{4,12}$")
MAX_MESSAGE_BYTES = 128 * 1024 * 1024
PROTOCOL_VERSION = 2
ACCESS_MODES = {"PUBLIC", "APPROVAL", "PASSWORD"}
rooms = {}


@dataclass
class ClientInfo:
    connection: object
    name: str
    color: list
    purpose: str


@dataclass
class Room:
    code: str
    server_id: str
    server_name: str
    access: str
    password: str
    host: object
    host_name: str
    host_color: list
    max_players: int
    project_size: int = 0
    clients: dict = field(default_factory=dict)
    pending: dict = field(default_factory=dict)
    next_peer_id: int = 1


async def send_json(connection, message):
    await connection.send(json.dumps(message, separators=(",", ":")))


async def safe_send(connection, message):
    try:
        await send_json(connection, message)
        return True
    except ConnectionClosed:
        return False


def room_summary(room):
    players = 1 + len(room.clients)
    return {
        "room": room.code,
        "server_id": room.server_id,
        "server_name": room.server_name,
        "host_name": room.host_name,
        "players": players,
        "max_players": room.max_players,
        "status": "FULL" if players >= room.max_players else "ONLINE",
        "access": room.access,
        "project_size": room.project_size,
    }


async def accept_client(room, peer_id):
    info = room.pending.pop(peer_id, None)
    if not info:
        return False
    room.clients[peer_id] = info
    await safe_send(info.connection, {
        "type": "room_joined",
        "room": room.code,
        "peer_id": peer_id,
        "server": room_summary(room),
    })
    await safe_send(room.host, {
        "type": "peer_joined",
        "peer_id": peer_id,
        "name": info.name,
        "color": info.color,
        "purpose": info.purpose,
    })
    return True


async def authenticate(connection):
    try:
        raw = await asyncio.wait_for(connection.recv(), timeout=15)
        message = json.loads(raw)
    except Exception:
        await send_json(connection, {
            "type": "error", "message": "Invalid or timed-out login"})
        return None
    if message.get("protocol") != PROTOCOL_VERSION:
        await send_json(connection, {
            "type": "error", "message": "Incompatible add-on version"})
        return None
    action = message.get("action")
    if action == "list":
        await send_json(connection, {
            "type": "server_list",
            "servers": sorted(
                [room_summary(room) for room in rooms.values()],
                key=lambda item: item["server_name"].lower()),
        })
        return None

    code = str(message.get("room", "")).strip().upper()
    password = str(message.get("password", ""))
    name = str(message.get("name", "User")).strip()[:40] or "User"
    color = list(message.get("color", [0.4, 0.7, 1.0]))[:3]
    purpose = str(message.get("purpose", "DOWNLOAD")).upper()
    if purpose not in {"DOWNLOAD", "COLLAB"}:
        purpose = "DOWNLOAD"
    if not ROOM_PATTERN.match(code):
        await send_json(connection, {
            "type": "error", "message": "Room code must be 4-12 letters or numbers"})
        return None

    if action == "create":
        if code in rooms:
            await send_json(connection, {
                "type": "error", "message": "That room code is already in use"})
            return None
        access = str(message.get("access", "PUBLIC")).upper()
        if access not in ACCESS_MODES:
            access = "PUBLIC"
        server_name = str(message.get("server_name", "Blender Server")).strip()[:64]
        max_players = max(2, min(16, int(message.get("max_players", 8))))
        project_size = max(0, int(message.get("project_size", 0)))
        room = Room(
            code=code,
            server_id=str(message.get("server_id", code))[:64],
            server_name=server_name or "Blender Server",
            access=access,
            password=password if access == "PASSWORD" else "",
            host=connection,
            host_name=name,
            host_color=color,
            max_players=max_players,
            project_size=project_size,
        )
        rooms[code] = room
        await send_json(connection, {
            "type": "room_created",
            "room": code,
            "server": room_summary(room),
        })
        return room, "HOST", 0

    if action == "join":
        room = rooms.get(code)
        if not room:
            await send_json(connection, {
                "type": "error", "message": "Server is no longer online"})
            return None
        if 1 + len(room.clients) >= room.max_players:
            await send_json(connection, {
                "type": "error", "message": "This server is full"})
            return None
        if room.access == "PASSWORD" and room.password != password:
            await send_json(connection, {
                "type": "error", "message": "Incorrect server password"})
            return None
        peer_id = room.next_peer_id
        room.next_peer_id += 1
        info = ClientInfo(connection, name, color, purpose)
        room.pending[peer_id] = info
        if room.access == "APPROVAL":
            await send_json(connection, {
                "type": "approval_pending",
                "room": code,
                "peer_id": peer_id,
                "server": room_summary(room),
            })
            await safe_send(room.host, {
                "type": "join_request",
                "peer_id": peer_id,
                "name": name,
                "color": color,
                "purpose": purpose,
            })
            return room, "PENDING", peer_id
        await accept_client(room, peer_id)
        return room, "CLIENT", peer_id

    await send_json(connection, {
        "type": "error", "message": "Expected list, create, or join"})
    return None


async def relay_loop(connection, room, role, peer_id):
    async for raw in connection:
        message = json.loads(raw)
        action = message.get("action")
        if role == "HOST" and action == "approval_response":
            target_id = int(message.get("peer_id", -1))
            info = room.pending.get(target_id)
            if not info:
                continue
            if message.get("accept") and 1 + len(room.clients) < room.max_players:
                await accept_client(room, target_id)
            else:
                room.pending.pop(target_id, None)
                await safe_send(info.connection, {
                    "type": "join_rejected",
                    "message": "The host rejected your join request"})
                asyncio.create_task(info.connection.close())
            continue
        if role == "HOST" and action == "kick":
            target_id = int(message.get("peer_id", -1))
            info = room.clients.pop(target_id, None)
            if info:
                await safe_send(info.connection, {
                    "type": "kicked",
                    "message": "The host removed you from the server"})
                await safe_send(room.host, {
                    "type": "peer_left", "peer_id": target_id})
                asyncio.create_task(info.connection.close())
            continue
        if role == "HOST" and action == "update_room":
            room.project_size = max(
                0, int(message.get("project_size", room.project_size)))
            continue

        data = message.get("data")
        if not isinstance(data, str) or len(data) > MAX_MESSAGE_BYTES:
            continue
        if role in {"CLIENT", "PENDING"} and action == "to_host":
            if peer_id in room.clients:
                await safe_send(room.host, {
                    "type": "relay", "peer_id": peer_id, "data": data})
        elif role == "HOST" and action == "to_peer":
            target = room.clients.get(int(message.get("peer_id", -1)))
            if target:
                await safe_send(target.connection, {
                    "type": "relay", "peer_id": 0, "data": data})
        elif role == "HOST" and action == "broadcast":
            exclude = int(message.get("exclude", -1))
            await asyncio.gather(*[
                safe_send(info.connection, {
                    "type": "relay", "peer_id": 0, "data": data})
                for pid, info in list(room.clients.items())
                if pid != exclude
            ])


async def handler(connection):
    authenticated = await authenticate(connection)
    if not authenticated:
        return
    room, role, peer_id = authenticated
    try:
        await relay_loop(connection, room, role, peer_id)
    except (ConnectionClosed, json.JSONDecodeError):
        pass
    finally:
        if role == "HOST" and rooms.get(room.code) is room:
            rooms.pop(room.code, None)
            connections = [
                info.connection
                for info in list(room.clients.values()) + list(room.pending.values())
            ]
            await asyncio.gather(*[
                safe_send(client, {"type": "room_closed"})
                for client in connections
            ])
            for client in connections:
                await client.close()
        elif peer_id in room.clients:
            room.clients.pop(peer_id, None)
            await safe_send(room.host, {
                "type": "peer_left", "peer_id": peer_id})
        elif peer_id in room.pending:
            room.pending.pop(peer_id, None)
            await safe_send(room.host, {
                "type": "join_request_cancelled", "peer_id": peer_id})


def process_request(connection, request):
    if request.path == "/health":
        return connection.respond(http.HTTPStatus.OK, "Live Collab relay is online\n")
    return None


async def main():
    port = int(os.environ.get("PORT", "8765"))
    async with serve(
            handler, "0.0.0.0", port, max_size=MAX_MESSAGE_BYTES,
            ping_interval=20, ping_timeout=30, compression="deflate",
            process_request=process_request):
        print(f"Live Collab relay listening on port {port}", flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
