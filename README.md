# Live Collab Relay 0.2.0

This is the public WebSocket relay used by the Blender Live Collab add-on. It
provides the server browser, public/approval/password access, player limits,
kick controls, project chunk forwarding, and live message forwarding.

Only the person deploying this service needs a Render account. Blender guests
need only the add-on ZIP and the resulting `wss://` relay URL.

## Render deployment

1. Put `server.py`, `requirements.txt`, `render.yaml`, and this file in the root
   of a GitHub repository.
2. In Render choose **New > Blueprint** and connect the repository.
3. Apply the Blueprint and wait for the service to become Live.
4. Convert the displayed HTTPS address to WebSocket form for Blender. Example:
   `https://example.onrender.com` becomes `wss://example.onrender.com`.

The included health endpoint is `/health`. The `render.yaml` starts the relay
with Python and installs `websockets==15.0.1`.

## Local test

```text
pip install -r requirements.txt
python server.py
```

The server reads `PORT` and defaults to `8765`. Local Blender testing can use
`ws://127.0.0.1:8765`; internet deployment must use TLS and `wss://`.

Rooms and password hashes are memory-only and disappear when hosts leave or the
service restarts. Project files are forwarded in chunks and are not written to
relay disk. This relay is not an end-to-end encrypted storage service; deploy it
under an account you trust.
