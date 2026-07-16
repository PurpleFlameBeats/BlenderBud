# Live Collab Relay

Public WebSocket relay for the Live Collab Blender add-on.

Run locally for testing:

    pip install -r requirements.txt
    python server.py

The server reads the PORT environment variable and defaults to 8765. Production
deployment should use TLS through a hosting provider, producing a wss:// URL.

For Render, push these files to a GitHub repository and create a Blueprint from
the included render.yaml. A Dockerfile is also included for other cloud hosts.

The server keeps rooms only in memory. It does not save Blender scenes or room
passwords to disk.

