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
rooms = {}


@dataclass
class Room:
    code: str
    password: str
    host: object
    host_name: str
    host_color: list
    clients: dict = field(default_factory=dict)
    next_peer_id: int = 1


async def send_json(connection, message):
    await connection.send(json.dumps(message, separators=(",", ":")))


async def safe_send(connection, message):
    try:
        await send_json(connection, message)
        return True
    except ConnectionClosed:
        return False


async def authenticate(connection):
    try:
        raw = await asyncio.wait_for(connection.recv(), timeout=12)
        message = json.loads(raw)
    except Exception:
        await send_json(connection, {
            "type": "error", "message": "Invalid or timed-out login"})
        return None
    action = message.get("action")
    code = str(message.get("room", "")).strip().upper()
    password = str(message.get("password", ""))
    name = str(message.get("name", "User"))[:40]
    color = list(message.get("color", [0.4, 0.7, 1.0]))[:3]
    if message.get("protocol") != 1:
        await send_json(connection, {
            "type": "error", "message": "Incompatible add-on version"})
        return None
    if not ROOM_PATTERN.match(code):
        await send_json(connection, {
            "type": "error", "message": "Room code must be 4-12 letters or numbers"})
        return None
    if action == "create":
        if code in rooms:
            await send_json(connection, {
                "type": "error", "message": "That room code is already in use"})
            return None
        room = Room(code, password, connection, name, color)
        rooms[code] = room
        await send_json(connection, {"type": "room_created", "room": code})
        return room, "HOST", 0
    if action == "join":
        room = rooms.get(code)
        if not room:
            await send_json(connection, {
                "type": "error", "message": "Room not found; ask the host to start it"})
            return None
        if room.password != password:
            await send_json(connection, {
                "type": "error", "message": "Incorrect room password"})
            return None
        if len(room.clients) >= 16:
            await send_json(connection, {
                "type": "error", "message": "This room is full"})
            return None
        peer_id = room.next_peer_id
        room.next_peer_id += 1
        room.clients[peer_id] = connection
        await send_json(connection, {
            "type": "room_joined", "room": code, "peer_id": peer_id})
        await safe_send(room.host, {
            "type": "peer_joined", "peer_id": peer_id,
            "name": name, "color": color})
        return room, "CLIENT", peer_id
    await send_json(connection, {
        "type": "error", "message": "Expected create or join"})
    return None


async def relay_loop(connection, room, role, peer_id):
    async for raw in connection:
        message = json.loads(raw)
        action = message.get("action")
        data = message.get("data")
        if not isinstance(data, str) or len(data) > MAX_MESSAGE_BYTES:
            continue
        if role == "CLIENT" and action == "to_host":
            await safe_send(room.host, {
                "type": "relay", "peer_id": peer_id, "data": data})
        elif role == "HOST" and action == "to_peer":
            target = room.clients.get(int(message.get("peer_id", -1)))
            if target:
                await safe_send(target, {
                    "type": "relay", "peer_id": 0, "data": data})
        elif role == "HOST" and action == "broadcast":
            exclude = int(message.get("exclude", -1))
            await asyncio.gather(*[
                safe_send(client, {
                    "type": "relay", "peer_id": 0, "data": data})
                for pid, client in list(room.clients.items())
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
            await asyncio.gather(*[
                safe_send(client, {"type": "room_closed"})
                for client in list(room.clients.values())
            ])
            for client in list(room.clients.values()):
                await client.close()
        elif role == "CLIENT":
            room.clients.pop(peer_id, None)
            await safe_send(room.host, {
                "type": "peer_left", "peer_id": peer_id})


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
