"""
Process-based order router.

Moves CLOB order submission off the main process while keeping synchronous
semantics for callers that wait on submit_limit_order().

Concurrent intents with the same token/side/price in a flush window are merged
into one place_limit_order (total size = sum of intent sizes).
"""

from __future__ import annotations

import multiprocessing as mp
import queue
import random
import threading
import time
import uuid
from typing import Any, Dict, Optional

from client.poly_client.poly_client import PolyClient


def _is_retryable_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(
        key in msg
        for key in (
            "request exception",
            "timed out",
            "timeout",
            "server disconnected",
            "network",
            "connection",
        )
    )


def _intent_group_key(intent: Dict[str, Any]) -> tuple[str, str, float]:
    return (
        str(intent["token_id"]),
        str(intent["side"]).upper(),
        float(intent["price"]),
    )


def _order_router_worker_main(
    private_key: str,
    host: str,
    chain_id: int,
    signature_type: int,
    funder: Optional[str],
    request_q: Any,
    result_q: Any,
    flush_window_ms: int,
    max_batch_size: int,
    max_retries: int,
) -> None:
    poly = PolyClient(
        private_key=private_key,
        host=host,
        chain_id=chain_id,
        signature_type=signature_type,
        funder=funder,
    )
    if not poly.is_available():
        result_q.put(
            {
                "kind": "_fatal",
                "error": "Order router process failed to initialize PolyClient.",
            }
        )

    def submit_single(intent: Dict[str, Any]) -> Dict[str, Any]:
        last_exc: Optional[Exception] = None
        for attempt in range(max_retries + 1):
            try:
                resp = poly.place_limit_order(
                    token_id=str(intent["token_id"]),
                    side=str(intent["side"]),
                    price=float(intent["price"]),
                    size=float(intent["size"]),
                )
                if resp is None:
                    raise RuntimeError("place_limit_order returned None")
                return {
                    "request_id": intent["request_id"],
                    "ok": True,
                    "response": resp,
                }
            except Exception as exc:
                last_exc = exc
                if attempt >= max_retries or not _is_retryable_error(exc):
                    break
                time.sleep(0.1 + random.random() * 0.15 * (attempt + 1))
        return {
            "request_id": intent["request_id"],
            "ok": False,
            "error": str(last_exc) if last_exc is not None else "unknown order error",
        }

    def submit_batch(intents: list[Dict[str, Any]]) -> list[Dict[str, Any]]:
        if len(intents) == 1:
            return [submit_single(intents[0])]

        grouped: Dict[tuple[str, str, float], list[Dict[str, Any]]] = {}
        for intent in intents:
            grouped.setdefault(_intent_group_key(intent), []).append(intent)

        results: list[Dict[str, Any]] = []
        for (token_id, side, price), group_intents in grouped.items():
            total_size = sum(float(intent["size"]) for intent in group_intents)
            merged_result = submit_single(
                {
                    "request_id": group_intents[0]["request_id"],
                    "token_id": token_id,
                    "side": side,
                    "price": price,
                    "size": total_size,
                }
            )
            for intent in group_intents:
                result = {
                    "request_id": intent["request_id"],
                    "ok": merged_result["ok"],
                }
                if merged_result.get("ok"):
                    result["response"] = merged_result.get("response")
                else:
                    result["error"] = merged_result.get("error")
                results.append(result)
        return results

    flush_window_sec = max(0.0, flush_window_ms / 1000.0)

    while True:
        try:
            first = request_q.get(timeout=0.25)
        except queue.Empty:
            continue

        if isinstance(first, dict) and first.get("kind") == "_stop":
            break

        batch = [first]
        deadline = time.monotonic() + flush_window_sec
        while len(batch) < max_batch_size:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                item = request_q.get(timeout=remaining)
            except queue.Empty:
                break
            if isinstance(item, dict) and item.get("kind") == "_stop":
                result_q.put(item)
                return
            batch.append(item)

        for result in submit_batch(batch):
            result_q.put(result)


class ProcessOrderRouter:
    """Facade in the main process; worker process owns PolyClient and submits orders."""

    def __init__(
        self,
        private_key: str,
        host: str,
        chain_id: int,
        signature_type: int,
        funder: Optional[str],
        flush_window_ms: int = 30,
        max_batch_size: int = 20,
        max_retries: int = 2,
        request_timeout_sec: float = 6.0,
    ) -> None:
        self._private_key = private_key
        self._host = host
        self._chain_id = chain_id
        self._signature_type = signature_type
        self._funder = funder
        self._flush_window_ms = flush_window_ms
        self._max_batch_size = max_batch_size
        self._max_retries = max_retries
        self._request_timeout_sec = request_timeout_sec

        self._request_q: Any = mp.Queue()
        self._result_q: Any = mp.Queue()
        self._process: Optional[mp.Process] = None
        self._collector_thread: Optional[threading.Thread] = None
        self._pending: Dict[str, Dict[str, Any]] = {}
        self._pending_lock = threading.Lock()
        self._fatal_error: Optional[str] = None

    def start(self) -> None:
        if self._process is not None and self._process.is_alive():
            return
        self._process = mp.Process(
            target=_order_router_worker_main,
            name="order-router-worker",
            args=(
                self._private_key,
                self._host,
                self._chain_id,
                self._signature_type,
                self._funder,
                self._request_q,
                self._result_q,
                self._flush_window_ms,
                self._max_batch_size,
                self._max_retries,
            ),
            daemon=True,
        )
        self._process.start()
        self._collector_thread = threading.Thread(
            target=self._collect_results,
            name="order-router-collector",
            daemon=True,
        )
        self._collector_thread.start()

    def stop(self) -> None:
        if self._process is None:
            return
        try:
            self._request_q.put({"kind": "_stop"})
        except Exception:
            pass
        self._process.join(timeout=2.0)
        if self._process.is_alive():
            self._process.terminate()
            self._process.join(timeout=1.0)
        self._process = None

    def _collect_results(self) -> None:
        while True:
            try:
                item = self._result_q.get(timeout=0.5)
            except queue.Empty:
                if self._process is not None and not self._process.is_alive():
                    break
                continue

            if not isinstance(item, dict):
                continue
            if item.get("kind") == "_fatal":
                self._fatal_error = str(item.get("error") or "order router fatal error")
                continue

            request_id = item.get("request_id")
            if not request_id:
                continue
            with self._pending_lock:
                waiter = self._pending.get(str(request_id))
            if waiter is None:
                continue
            with waiter["lock"]:
                waiter["result"] = item
                waiter["lock"].notify_all()

    def submit_limit_order(
        self,
        token_id: str,
        side: str,
        price: float,
        size: float,
        wait: bool = True,
        timeout_sec: Optional[float] = None,
    ) -> Any:
        if self._process is None or not self._process.is_alive():
            raise RuntimeError("Order router process is not running.")
        if self._fatal_error:
            raise RuntimeError(self._fatal_error)

        request_id = str(uuid.uuid4())
        waiter = {"lock": threading.Condition(), "result": None}
        with self._pending_lock:
            self._pending[request_id] = waiter

        payload = {
            "request_id": request_id,
            "token_id": token_id,
            "side": side,
            "price": price,
            "size": size,
            "created_ts": time.time(),
        }
        self._request_q.put(payload)

        if not wait:
            with self._pending_lock:
                self._pending.pop(request_id, None)
            return {"queued": True, "request_id": request_id}

        deadline = time.monotonic() + (timeout_sec if timeout_sec is not None else self._request_timeout_sec)
        with waiter["lock"]:
            while waiter["result"] is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    with self._pending_lock:
                        self._pending.pop(request_id, None)
                    raise TimeoutError(f"Order router timed out waiting for request_id={request_id}")
                waiter["lock"].wait(timeout=min(0.25, remaining))

        result = waiter["result"]
        with self._pending_lock:
            self._pending.pop(request_id, None)

        if not isinstance(result, dict):
            raise RuntimeError(f"Order router returned invalid result for request_id={request_id}")
        if not result.get("ok"):
            raise RuntimeError(str(result.get("error") or "order router submit failed"))
        return result.get("response")
