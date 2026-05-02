"""WebSocket worker that runs in a dedicated child process.

The worker owns a single websocket-client `WebSocketApp` connected to
Polymarket's CLOB market channel. It forwards every JSON-decoded frame to
the parent process via ``event_q`` and accepts subscribe/unsubscribe/shutdown
commands from the parent via ``control_q``.

Running the WebSocket in its own process is what gives the bot a hard
guarantee against GIL starvation: no number of trader threads in the parent
can block the socket reader, the application-level "PING" keepalive, or the
WS-protocol PONG handler that live in this module.

This module is intentionally small and dependency-light. It must remain
import-clean (no side effects at import time) so a freshly spawned child
interpreter can load it quickly and deterministically.

Public entry point: :func:`ws_worker_main`.

Wire protocol on the queues
---------------------------
``event_q`` (child -> parent)
    - Any JSON object/array received on the socket is forwarded as a dict
      (lists are flattened: each element is put on the queue separately).
    - ``{"event_type": "_status", "connected": bool}`` whenever the socket
      transitions between connected and disconnected.
    - ``{"event_type": "_error",  "error":   str}``  on protocol/library
      errors. These are informational only; the worker auto-reconnects.

``control_q`` (parent -> child)
    - ``{"kind": "subscribe",        "asset_ids": [...]}``
        Initial subscribe (use immediately after a fresh connect).
    - ``{"kind": "subscribe_update", "asset_ids": [...]}``
        Dynamic add of asset ids on an already-subscribed socket.
    - ``{"kind": "unsubscribe",      "asset_ids": [...]}``
        Dynamic remove.
    - ``{"kind": "shutdown"}``
        Graceful exit. The worker closes the socket and returns.
"""
from __future__ import annotations

import json
import threading
import time
from typing import Any

# We deliberately import websocket-client lazily inside the entry point so
# that simply importing this module in the parent (e.g. for type hints) is
# free. The library installs a few module-level state objects we don't want
# to pay for unless we're actually going to run.
# pyright: reportMissingImports=false


# Application-level keepalive cadence. Polymarket's CLOB requires a
# periodic literal "PING" text frame; the WS protocol-level ping/pong is
# not treated as a valid keepalive. Ten seconds matches the documented
# recommendation and the existing user-channel keepalive in PolymarketBot.
_PING_INTERVAL_SEC = 10.0

# Bounds for the auto-reconnect backoff inside the child. The parent does
# not need to drive reconnects; the child handles them transparently and
# only emits status events.
_RECONNECT_INITIAL_DELAY_SEC = 1.0
_RECONNECT_MAX_DELAY_SEC = 10.0
_RECONNECT_BACKOFF_FACTOR = 1.5

# How long the worker will block on control_q when polling for commands.
# Short enough that shutdown is responsive, long enough that the polling
# itself is cheap.
_CONTROL_POLL_TIMEOUT_SEC = 0.5

# Inactivity watchdog: if we go this long without receiving any frame from
# Polymarket while the socket is "connected", force a reconnect. This
# works around a known server-side bug where the CLOB WSS accepts the
# subscribe but never sends book data — see
# https://github.com/Polymarket/py-clob-client/issues/292. The threshold
# is comfortably larger than the 10-second app-level PING cadence so a
# healthy idle socket is never killed.
_INACTIVITY_TIMEOUT_SEC = 90.0
_WATCHDOG_POLL_SEC = 10.0


def _safe_put(queue: Any, msg: dict) -> None:
    """Best-effort put_nowait that swallows full-queue errors.

    Dropping a frame is preferable to blocking the socket reader. The
    parent dispatcher should size ``event_q`` generously (>= 10k) so this
    drop path is never reached under normal load.
    """
    try:
        queue.put_nowait(msg)
    except Exception:
        pass


def ws_worker_main(ws_url: str, event_q: Any, control_q: Any) -> None:
    """Child-process entry point.

    Args:
        ws_url:    Full WebSocket URL (e.g. CLOB market endpoint).
        event_q:   ``multiprocessing.Queue`` for child -> parent traffic.
        control_q: ``multiprocessing.Queue`` for parent -> child traffic.
    """
    import websocket  # local import keeps module import-clean

    # Mutable state shared between the inner threads. Using a dict avoids
    # the need for ``nonlocal`` declarations and keeps assignments visible
    # across the closures below.
    #
    # ``subscribed_ids`` tracks the asset_ids requested by the parent so we
    # can transparently replay the subscribe on every reconnect — without
    # this the parent would need to be notified and re-issue a subscribe
    # itself, which races with the auto-reconnect supervision loop.
    #
    # ``last_rx_monotonic`` powers the inactivity watchdog (see issue #292
    # for the Polymarket-side silent-freeze bug we're working around).
    state: dict = {
        "ws": None,                  # active websocket.WebSocketApp, or None
        "connected": False,
        "stop": False,
        "subscribed_ids": [],        # list[str] of asset_ids to (re)subscribe
        "last_rx_monotonic": 0.0,    # time.monotonic() of most recent frame
    }

    def emit_status(connected: bool) -> None:
        _safe_put(event_q, {"event_type": "_status", "connected": connected})

    def _send_subscribe(ws, asset_ids: list) -> None:
        """Send the market-channel subscribe payload.

        We deliberately omit ``custom_feature_enabled`` — that flag enables
        ``best_bid_ask`` / ``new_market`` / ``market_resolved`` events that
        this bot does not consume, and empirically increases the chance
        the server enters the silent-freeze state from issue #292.
        """
        if not asset_ids:
            return
        payload = {"type": "market", "assets_ids": list(asset_ids)}
        ws.send(json.dumps(payload))

    def on_open(ws):  # noqa: ARG001 — websocket-client passes the app
        state["connected"] = True
        state["last_rx_monotonic"] = time.monotonic()
        emit_status(True)
        # Replay subscription on every (re)connect so the parent never
        # has to re-issue it. Safe on first connect: subscribed_ids is
        # empty and _send_subscribe is a no-op.
        try:
            _send_subscribe(ws, state["subscribed_ids"])
        except Exception as e:
            _safe_put(event_q, {
                "event_type": "_error",
                "error": f"replay subscribe failed: {e}",
            })

    def on_close(ws, status_code, reason):  # noqa: ARG001
        state["connected"] = False
        emit_status(False)

    def on_error(ws, error):  # noqa: ARG001
        _safe_put(event_q, {"event_type": "_error", "error": str(error)})

    def on_message(ws, message):  # noqa: ARG001
        # Skip empty frames. We accept BOTH ``str`` and ``bytes`` payloads:
        # with ``skip_utf8_validation=True`` (set on run_forever for perf)
        # websocket-client delivers text frames as raw bytes — historically
        # we silently dropped those, which masked the entire data stream.
        # Polymarket's payloads are always UTF-8 JSON regardless of how
        # the library hands them to us.
        if not message:
            return
        if isinstance(message, bytes):
            try:
                message = message.decode("utf-8")
            except UnicodeDecodeError:
                return  # genuine non-UTF-8 binary; nothing useful for us
        state["last_rx_monotonic"] = time.monotonic()
        try:
            data = json.loads(message)
        except json.JSONDecodeError:
            return  # non-JSON server text (e.g. "PONG") is ignored
        # Polymarket sometimes batches events into a JSON array. Flatten
        # so the parent's dispatcher sees one event per get().
        if isinstance(data, list):
            for item in data:
                if isinstance(item, dict):
                    _safe_put(event_q, item)
        elif isinstance(data, dict):
            _safe_put(event_q, data)

    def control_listener() -> None:
        """Translate parent commands into ws.send(...) calls.

        If the socket isn't up yet when a command arrives, the command is
        re-queued so we can retry once the connection is established.
        This makes startup ordering (subscribe-before-connect) safe.
        """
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

            ws = state["ws"]
            if ws is None or not state["connected"]:
                # Socket isn't ready yet; defer this command. Sleeping
                # briefly avoids a hot loop when several commands arrive
                # before the first connect completes.
                try:
                    control_q.put(msg)
                except Exception:
                    pass
                time.sleep(0.2)
                continue

            try:
                if kind == "subscribe":
                    ids = list(msg.get("asset_ids") or [])
                    # Remember for transparent replay on reconnect (see on_open).
                    state["subscribed_ids"] = list(ids)
                    _send_subscribe(ws, ids)
                elif kind == "subscribe_update":
                    ids = list(msg.get("asset_ids") or [])
                    # Append (don't replace) — the dynamic-subscribe path adds
                    # tokens to an already-active subscription.
                    existing = list(state.get("subscribed_ids") or [])
                    state["subscribed_ids"] = existing + [i for i in ids if i not in existing]
                    ws.send(json.dumps({
                        "type": "market",
                        "assets_ids": ids,
                        "operation": "subscribe",
                    }))
                elif kind == "unsubscribe":
                    ids = list(msg.get("asset_ids") or [])
                    state["subscribed_ids"] = [
                        i for i in (state.get("subscribed_ids") or []) if i not in ids
                    ]
                    ws.send(json.dumps({
                        "type": "market",
                        "assets_ids": ids,
                        "operation": "unsubscribe",
                    }))
                elif kind == "raw_send":
                    payload = msg.get("payload")
                    if isinstance(payload, str):
                        ws.send(payload)
                    else:
                        ws.send(json.dumps(payload))
            except Exception as e:
                _safe_put(event_q, {
                    "event_type": "_error",
                    "error": f"control send failed ({kind}): {e}",
                })

    def ping_loop() -> None:
        """Periodic application-level "PING" text frame keepalive."""
        while not state["stop"]:
            time.sleep(_PING_INTERVAL_SEC)
            ws = state["ws"]
            if ws is None or not state["connected"]:
                continue
            try:
                ws.send("PING")
            except Exception:
                # Single send failure is non-fatal; run_forever will surface
                # any real disconnect via on_close.
                pass

    def inactivity_watchdog() -> None:
        """Force-reconnect when the server stops sending data while still
        keeping the TCP connection alive.

        Polymarket's CLOB WSS has a documented failure mode (issue #292)
        where the server accepts the subscribe but emits zero book frames
        for arbitrarily long. PING/PONG continues to work, so the protocol
        ping_timeout never trips and the dispatch chain stays silent. The
        only known recovery is to force a fresh TCP connection.

        Resetting ``last_rx_monotonic`` after triggering avoids retriggering
        on the same stuck socket while the close+reconnect cycle is in
        flight.
        """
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
                    f"inactivity watchdog: no frames in "
                    f"{_INACTIVITY_TIMEOUT_SEC:.0f}s — forcing reconnect"
                ),
            })
            try:
                ws.close()
            except Exception:
                pass
            # Give the reconnect loop time to spin up before we evaluate
            # again, otherwise we'd immediately retrip on the new socket
            # before its first frame arrives.
            state["last_rx_monotonic"] = time.monotonic()

    threading.Thread(target=control_listener,    daemon=True, name="ws-control").start()
    threading.Thread(target=ping_loop,           daemon=True, name="ws-ping").start()
    threading.Thread(target=inactivity_watchdog, daemon=True, name="ws-watchdog").start()

    # Auto-reconnect supervision loop. run_forever() returns whenever the
    # socket is closed (cleanly or otherwise); we then back off and try
    # again until the parent issues "shutdown".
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
            # websocket-client requires ping_interval > ping_timeout. We keep
            # both relatively generous because Polymarket's app-level "PING"
            # text keepalive (every 10s, sent above) is what actually
            # prevents idle-drop; the WS-protocol ping/pong below is purely
            # defence-in-depth for dead-TCP detection.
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
