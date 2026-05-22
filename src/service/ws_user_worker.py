"""User-channel WebSocket worker that runs in a dedicated child process.

Mirrors :mod:`service.ws_worker` (market/orderbook channel): owns a single
``websocket-client`` ``WebSocketApp`` connected to Polymarket's CLOB user
channel, forwards JSON frames to the parent via ``event_q``, and accepts
subscribe / unsubscribe / shutdown commands via ``control_q``.

Public entry point: :func:`ws_user_worker_main`.

Wire protocol on the queues
---------------------------
``event_q`` (child -> parent)
    - Any JSON object received on the socket (lists are flattened).
    - ``{"event_type": "_status", "connected": bool}`` on connect/disconnect.
    - ``{"event_type": "_error",  "error":   str}`` on protocol/library errors.

``control_q`` (parent -> child)
    - ``{"kind": "subscribe", "markets": [...], "auth": {apiKey, secret, passphrase}}``
        Initial user subscribe (required soon after connect).
    - ``{"kind": "subscribe_update", "markets": [...]}``
        Dynamic add of condition IDs.
    - ``{"kind": "unsubscribe",      "markets": [...]}``
        Dynamic remove.
    - ``{"kind": "shutdown"}``
        Graceful exit.
"""
from __future__ import annotations

import json
import threading
import time
from typing import Any

_PING_INTERVAL_SEC = 10.0
_RECONNECT_INITIAL_DELAY_SEC = 1.0
_RECONNECT_MAX_DELAY_SEC = 10.0
_RECONNECT_BACKOFF_FACTOR = 1.5
_CONTROL_POLL_TIMEOUT_SEC = 0.5
_INACTIVITY_TIMEOUT_SEC = 90.0
_WATCHDOG_POLL_SEC = 10.0


def _safe_put(queue: Any, msg: dict) -> None:
    try:
        queue.put_nowait(msg)
    except Exception:
        pass


def _send_user_subscribe(ws, auth: dict, markets: list) -> None:
    """Initial user-channel subscribe: auth + type + markets."""
    if not auth:
        return
    payload = {
        "auth": {
            "apiKey": auth.get("apiKey"),
            "secret": auth.get("secret"),
            "passphrase": auth.get("passphrase"),
        },
        "markets": list(markets or []),
        "type": "user",
    }
    ws.send(json.dumps(payload))


def ws_user_worker_main(ws_url: str, event_q: Any, control_q: Any) -> None:
    """Child-process entry point for the user WebSocket channel."""
    import websocket

    state: dict = {
        "ws": None,
        "connected": False,
        "stop": False,
        "auth": None,
        "subscribed_markets": [],
        "last_rx_monotonic": 0.0,
    }

    def emit_status(connected: bool) -> None:
        _safe_put(event_q, {"event_type": "_status", "connected": connected})

    def on_open(ws):  # noqa: ARG001
        state["connected"] = True
        state["last_rx_monotonic"] = time.monotonic()
        emit_status(True)
        try:
            auth = state.get("auth")
            markets = list(state.get("subscribed_markets") or [])
            if auth:
                _send_user_subscribe(ws, auth, markets)
        except Exception as e:
            _safe_put(event_q, {
                "event_type": "_error",
                "error": f"replay user subscribe failed: {e}",
            })

    def on_close(ws, status_code, reason):  # noqa: ARG001
        state["connected"] = False
        emit_status(False)

    def on_error(ws, error):  # noqa: ARG001
        _safe_put(event_q, {"event_type": "_error", "error": str(error)})

    def on_message(ws, message):  # noqa: ARG001
        if not message:
            return
        if isinstance(message, bytes):
            try:
                message = message.decode("utf-8")
            except UnicodeDecodeError:
                return
        state["last_rx_monotonic"] = time.monotonic()
        try:
            data = json.loads(message)
        except json.JSONDecodeError:
            return
        if isinstance(data, list):
            for item in data:
                if isinstance(item, dict):
                    _safe_put(event_q, item)
        elif isinstance(data, dict):
            _safe_put(event_q, data)

    def control_listener() -> None:
        while not state["stop"]:
            try:
                msg = control_q.get(timeout=_CONTROL_POLL_TIMEOUT_SEC)
            except Exception:
                continue
            if not isinstance(msg, dict):
                continue

            kind = msg.get("kind")

            if kind == "shutdown":
                state["stop"] = True
                ws = state["ws"]
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:
                        pass
                return

            if kind == "subscribe":
                auth = msg.get("auth")
                if isinstance(auth, dict):
                    state["auth"] = dict(auth)
                state["subscribed_markets"] = list(msg.get("markets") or [])
            elif kind == "subscribe_update":
                ids = list(msg.get("markets") or [])
                existing = list(state.get("subscribed_markets") or [])
                state["subscribed_markets"] = existing + [
                    i for i in ids if i not in existing
                ]
            elif kind == "unsubscribe":
                ids = list(msg.get("markets") or [])
                state["subscribed_markets"] = [
                    m for m in (state.get("subscribed_markets") or []) if m not in ids
                ]

            ws = state["ws"]
            if ws is None or not state["connected"]:
                if kind != "subscribe":
                    try:
                        control_q.put(msg)
                    except Exception:
                        pass
                    time.sleep(0.2)
                continue

            try:
                if kind == "subscribe":
                    if state["auth"]:
                        _send_user_subscribe(ws, state["auth"], state["subscribed_markets"])
                elif kind == "subscribe_update":
                    ids = list(msg.get("markets") or [])
                    existing = list(state.get("subscribed_markets") or [])
                    state["subscribed_markets"] = existing + [
                        i for i in ids if i not in existing
                    ]
                    ws.send(json.dumps({"markets": ids, "operation": "subscribe"}))
                elif kind == "unsubscribe":
                    ids = list(msg.get("markets") or [])
                    state["subscribed_markets"] = [
                        m for m in (state.get("subscribed_markets") or []) if m not in ids
                    ]
                    ws.send(json.dumps({"markets": ids, "operation": "unsubscribe"}))
            except Exception as e:
                _safe_put(event_q, {
                    "event_type": "_error",
                    "error": f"user control send failed ({kind}): {e}",
                })

    def ping_loop() -> None:
        while not state["stop"]:
            time.sleep(_PING_INTERVAL_SEC)
            ws = state["ws"]
            if ws is None or not state["connected"]:
                continue
            try:
                ws.send("PING")
            except Exception:
                pass

    def inactivity_watchdog() -> None:
        while not state["stop"]:
            time.sleep(_WATCHDOG_POLL_SEC)
            if not state["connected"]:
                continue
            last = state.get("last_rx_monotonic") or 0.0
            if last <= 0.0:
                continue
            if time.monotonic() - last < _INACTIVITY_TIMEOUT_SEC:
                continue
            ws = state["ws"]
            if ws is None:
                continue
            _safe_put(event_q, {
                "event_type": "_error",
                "error": (
                    f"user inactivity watchdog: no frames in "
                    f"{_INACTIVITY_TIMEOUT_SEC:.0f}s — forcing reconnect"
                ),
            })
            try:
                ws.close()
            except Exception:
                pass
            state["last_rx_monotonic"] = time.monotonic()

    threading.Thread(target=control_listener, daemon=True, name="ws-user-control").start()
    threading.Thread(target=ping_loop, daemon=True, name="ws-user-ping").start()
    threading.Thread(target=inactivity_watchdog, daemon=True, name="ws-user-watchdog").start()

    delay = _RECONNECT_INITIAL_DELAY_SEC
    while not state["stop"]:
        ws_app = websocket.WebSocketApp(
            ws_url,
            on_open=on_open,
            on_close=on_close,
            on_error=on_error,
            on_message=on_message,
        )
        state["ws"] = ws_app
        try:
            ws_app.run_forever(
                ping_interval=30,
                ping_timeout=20,
                skip_utf8_validation=True,
            )
        except Exception as e:
            _safe_put(event_q, {"event_type": "_error", "error": str(e)})
        finally:
            state["ws"] = None
            state["connected"] = False

        if state["stop"]:
            break

        time.sleep(delay)
        delay = min(delay * _RECONNECT_BACKOFF_FACTOR, _RECONNECT_MAX_DELAY_SEC)
