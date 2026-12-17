#!/usr/bin/env python3
"""Local session queue for a Responses API backend.

Each session needs an explicit grant. The gateway suspends new work on
upstream overload. Grants, counters and queued bodies stay in memory.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from collections import deque
from dataclasses import dataclass
import fcntl
import gzip
import ipaddress
import io
import json
import logging
import math
import os
from pathlib import Path
import signal
import socket
import stat
import time
from typing import Any
import uuid
import zlib

# aiohttp builds its default HTTPS context during import.
if __name__ == "__main__":
    os.environ.pop("SSLKEYLOGFILE", None)

import aiohttp
from aiohttp import web
from multidict import CIMultiDict
from yarl import URL
import zstandard

from owner_transport import owner_connector, verify_peer


LOG = logging.getLogger("cfs")
ERROR_BODY_LIMIT = 64 * 1024
RESPONSE_SUCCESS_INSPECTION_LIMIT = 1024 * 1024
UPSTREAM_503_EVENT_LIMIT = 256 * 1024
MAX_RESUMED_SESSIONS = 64
FREEZE_HTTP_STATUSES = frozenset({429, 502, 503})
RESPONSE_PATHS = frozenset(
    {"/responses", "/v1/responses", "/responses/compact", "/v1/responses/compact"}
)
HOP_HEADERS = frozenset(
    {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
     "te", "trailer", "transfer-encoding", "upgrade", "content-length"}
)


@dataclass(frozen=True)
class GatewayConfig:
    upstream: str
    listen_host: str = "127.0.0.1"
    port: int = 8000
    runtime_dir: Path = Path.home() / ".local/state/cfs"
    max_inflight: int = 4
    initial_inflight: int = 1
    ramp_step: int = 1
    ramp_interval: float = 5.0
    idle_reset: float = 30.0
    max_pending: int = 128
    heartbeat: float = 15.0
    max_request_bytes: int = 32 * 1024 * 1024
    max_buffered_bytes: int = 256 * 1024 * 1024
    upload_timeout: float = 60.0
    freeze_502_threshold: int = 3
    freeze_502_window: float = 30.0

    def __post_init__(self) -> None:
        object.__setattr__(self, "runtime_dir", Path(self.runtime_dir).expanduser())
        url = URL(self.upstream)
        if (url.scheme != "http" or not url.host or not ipaddress.ip_address(url.host).is_loopback
                or url.user is not None or url.query_string or url.fragment):
            raise ValueError("Use a loopback HTTP URL without credentials, query or fragment.")
        if not ipaddress.ip_address(self.listen_host).is_loopback or not 1 <= self.port <= 65535:
            raise ValueError("A loopback address and valid port are required.")
        if url.port == self.port and url.host == self.listen_host:
            raise ValueError("The upstream must be separate from the proxy.")
        if self.max_inflight < 0 or self.max_pending < 0:
            raise ValueError("max_inflight and max_pending must be nonnegative")
        if not math.isfinite(self.upload_timeout) or self.upload_timeout <= 0:
            raise ValueError("upload_timeout must be finite and positive")
        if self.initial_inflight < 1 or self.ramp_step < 1:
            raise ValueError("initial_inflight and ramp_step must be positive")
        if any(not math.isfinite(value) or value <= 0
               for value in (self.ramp_interval, self.idle_reset)):
            raise ValueError("ramp_interval and idle_reset must be finite and positive")
        if (not math.isfinite(self.heartbeat) or self.heartbeat <= 0
                or min(self.max_request_bytes, self.max_buffered_bytes) < 1):
            raise ValueError("heartbeat must be finite and positive and byte limits must be positive")
        if (self.freeze_502_threshold < 1 or not math.isfinite(self.freeze_502_window)
                or self.freeze_502_window <= 0):
            raise ValueError("freeze_502_threshold must be positive and freeze_502_window finite")


def _private_directory(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid():
        raise ValueError("runtime directory must be an owned directory, not a symlink")
    if info.st_mode & 0o077:
        raise ValueError("Use a private runtime directory (mode 0700).")


def _clean_headers(raw_headers: Any, *, request: bool = False) -> CIMultiDict[str]:
    pairs = [(name.decode("latin-1"), value.decode("latin-1"))
             for name, value in raw_headers]
    excluded = set(HOP_HEADERS)
    for name, value in pairs:
        if name.lower() == "connection":
            excluded.update(token.strip().lower() for token in value.split(","))
    if request:
        excluded.add("host")
    return CIMultiDict((name, value) for name, value in pairs
                      if name.lower() not in excluded)


def _strict_response_json(raw: bytes) -> Any:
    def reject_constant(value: str) -> None:
        raise ValueError("non-JSON constant")

    def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result

    return json.loads(raw.decode("utf-8-sig"), parse_constant=reject_constant,
                      object_pairs_hook=unique_object)


def _response_has_failure(value: dict[str, Any]) -> bool:
    status = value.get("status")
    return (value.get("error") is not None
            or value.get("incomplete_details") is not None
            or (isinstance(status, str)
                and status in {"failed", "incomplete", "cancelled", "canceled", "error"}))


def _response_has_id(value: dict[str, Any]) -> bool:
    identifier = value.get("id")
    return isinstance(identifier, str) and bool(identifier.strip())


class _UpstreamFreezeObserver:
    """Recognize terminal upstream failures with bounded SSE event storage.

    Each event has its own byte limit. Discarding a malformed or oversized
    event must not hide a later failure in a long response. Only structured
    terminal events count; generated text and tool arguments are never scanned.
    """

    def __init__(self):
        self._line = bytearray()
        self._data: list[bytes] = []
        self._event_name: bytes | None = None
        self._event_size = 0
        self._discard = False
        self._line_open = False
        self._skip_lf = False
        self._first_line = True
        self.status_code: int | None = None

    def feed(self, chunk: bytes) -> bool:
        if self.status_code is not None:
            return False
        position = 0
        while position < len(chunk):
            if self._skip_lf:
                self._skip_lf = False
                if chunk[position] == 10:
                    position += 1
                    continue
            cr = chunk.find(b"\r", position)
            lf = chunk.find(b"\n", position)
            endings = [offset for offset in (cr, lf) if offset >= 0]
            end = min(endings) if endings else len(chunk)
            self._line_open = self._line_open or end > position
            if not self._discard:
                self._event_size += end - position + (end < len(chunk))
                if self._event_size > UPSTREAM_503_EVENT_LIMIT:
                    self._discard = True
                    self._line.clear()
                    self._data.clear()
                    self._event_name = None
                else:
                    self._line.extend(chunk[position:end])
            if end == len(chunk):
                return False
            self._skip_lf = chunk[end] == 13
            if self._discard:
                # An empty physical line ends even a discarded event. A
                # chunk starting mid-line does not itself make that line empty.
                empty_line = not self._line_open
                self._first_line = False
                if empty_line:
                    self._reset_event()
            else:
                if self._consume_line(bytes(self._line)):
                    return True
                self._line.clear()
            self._line_open = False
            position = end + 1
        return False

    def _reset_event(self) -> None:
        self._line.clear()
        self._data.clear()
        self._event_name = None
        self._event_size = 0
        self._discard = False
        self._line_open = False

    def _consume_line(self, line: bytes) -> bool:
        if self._first_line:
            line = line.removeprefix(b"\xef\xbb\xbf")
            self._first_line = False
        if not line:
            found = self._matches_event()
            self._reset_event()
            return found
        if not line.startswith(b":"):
            name, _, value = line.partition(b":")
            value = value.removeprefix(b" ")
            if name == b"data":
                self._data.append(value)
            elif name == b"event":
                self._event_name = value
        return False

    def _matches_event(self) -> bool:
        if not self._data:
            return False
        try:
            payload = _strict_response_json(b"\n".join(self._data))
        except (ValueError, RecursionError):
            return False
        if not isinstance(payload, dict):
            return False
        event_type = payload.get("type")
        if not isinstance(event_type, str) or event_type not in {"response.failed", "error"}:
            return False
        if self._event_name not in {None, b"", b"message", event_type.encode()}:
            return False
        container = payload.get("response") if event_type == "response.failed" else payload
        if not isinstance(container, dict):
            return False
        error = container.get("error")
        if isinstance(error, dict):
            if error.get("code") == "upstream_http_503":
                self.status_code = 503
        return self.status_code is not None


class _ResponseSuccessObserver:
    """Observe a bounded copy without changing or delaying forwarded bytes.

    Success is only evidence at clean upstream EOF. Once inspection is invalid
    or too large, stop retaining bytes and conservatively decline to reset the
    failure counter. The proxy continues forwarding the original response.
    """

    def __init__(self, content_type: str, *, compact: bool = False):
        media_type = content_type.split(";", 1)[0].strip().lower()
        self._sse = media_type == "text/event-stream"
        self._valid = self._sse or media_type == "application/json" or (
            media_type.startswith("application/") and media_type.endswith("+json"))
        self._compact = compact
        self._body = bytearray()
        self._line = bytearray()
        self._data: list[bytes] = []
        self._event_name: str | None = None
        self._event_size = 0
        self._skip_lf = False
        self._first_line = True
        self._completed = False

    def _invalidate(self) -> None:
        self._valid = False
        self._body.clear()
        self._line.clear()
        self._data.clear()

    def feed(self, chunk: bytes) -> None:
        if not self._valid:
            return
        if not self._sse:
            if len(self._body) + len(chunk) > RESPONSE_SUCCESS_INSPECTION_LIMIT:
                self._invalidate()
            else:
                self._body.extend(chunk)
            return
        position = 0
        while position < len(chunk) and self._valid:
            # A CR may terminate a line at a chunk boundary; its optional LF
            # belongs to the same delimiter, not a second empty line.
            if self._skip_lf:
                self._skip_lf = False
                if chunk[position] == 10:
                    position += 1
                    continue
            cr = chunk.find(b"\r", position)
            lf = chunk.find(b"\n", position)
            endings = [offset for offset in (cr, lf) if offset >= 0]
            end = min(endings) if endings else len(chunk)
            self._event_size += end - position + (end < len(chunk))
            if self._event_size > RESPONSE_SUCCESS_INSPECTION_LIMIT:
                self._invalidate()
                return
            self._line.extend(chunk[position:end])
            if end == len(chunk):
                return
            self._skip_lf = chunk[end] == 13
            self._consume_line(bytes(self._line))
            self._line.clear()
            position = end + 1

    def _consume_line(self, line: bytes) -> None:
        if self._first_line:
            line = line.removeprefix(b"\xef\xbb\xbf")
            self._first_line = False
        try:
            decoded = line.decode("utf-8")
        except UnicodeError:
            self._invalidate()
            return
        if not line:
            self._consume_event()
            self._data.clear()
            self._event_name = None
            self._event_size = 0
        elif not line.startswith(b":"):
            name, separator, value = decoded.partition(":")
            if separator and value.startswith(" "):
                value = value[1:]
            if name == "data":
                self._data.append(value.encode("utf-8"))
            elif name == "event":
                self._event_name = value

    def _consume_event(self) -> None:
        completions = {"response.completed"}
        failures = {"error", "response.error", "response.failed", "response.incomplete",
                    "response.cancelled", "response.canceled"}
        if self._event_name in failures:
            self._invalidate()
            return
        if not self._data:
            return
        raw = b"\n".join(self._data)
        if raw.strip() == b"[DONE]":
            return  # Completion still requires a validated terminal Response event.
        try:
            payload = _strict_response_json(raw)
        except (ValueError, RecursionError):
            self._invalidate()
            return
        if not isinstance(payload, dict) or _response_has_failure(payload):
            self._invalidate()
            return
        event_type = payload.get("type")
        response = payload.get("response")
        if (not isinstance(event_type, str) or event_type in failures
                or (isinstance(response, dict) and _response_has_failure(response))):
            self._invalidate()
            return
        if event_type in completions or self._event_name in completions:
            if (event_type not in completions
                    or self._event_name not in {None, "", "message", event_type}
                    or not isinstance(response, dict)
                    or not _response_has_id(response)
                    or ("status" in response and response["status"] != "completed")):
                self._invalidate()
                return
            self._completed = True

    def finish(self) -> bool:
        if not self._valid:
            return False
        if self._sse:
            # An unterminated event is not dispatched by SSE. Even after an
            # earlier completion it may be a truncated failure event.
            return (self._completed and not self._line and not self._data
                    and self._event_name is None)
        try:
            payload = _strict_response_json(bytes(self._body))
        except (ValueError, RecursionError):
            return False
        if (not isinstance(payload, dict) or _response_has_failure(payload)
                or not _response_has_id(payload)):
            return False
        if self._compact and payload.get("object") == "response.compaction":
            return (isinstance(payload.get("output"), list)
                    and ("status" not in payload or payload["status"] == "completed"))
        return payload.get("object") == "response" and payload.get("status") == "completed"


def _session_uuid(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("session ID must be a canonical UUID")
    try:
        if str(uuid.UUID(value)) != value:
            raise ValueError("noncanonical UUID")
    except ValueError:
        raise ValueError("session ID must be a canonical UUID") from None
    return value


def _request_session(request: web.Request) -> tuple[str | None, str | None]:
    """Keep native root sessions distinct from fork prompt-cache affinity.

    Codex may retain the source session's cache key in ``session-id`` after a
    fork. Its native thread header and turn metadata identify the new root.
    Only that coherent root tuple can override an otherwise valid header;
    child threads remain grouped under their root session.
    """
    values = request.headers.getall("session-id", []) + request.headers.getall("session_id", [])
    if not values:
        return None, "missing_session_id"
    try:
        session_id = _session_uuid(values[0])
        if any(_session_uuid(value) != session_id for value in values):
            return None, "conflicting_session_id"

        thread_values = (request.headers.getall("thread-id", [])
                         + request.headers.getall("thread_id", []))
        thread_id = _session_uuid(thread_values[0]) if thread_values else None
        if any(_session_uuid(value) != thread_id for value in thread_values):
            return None, "conflicting_thread_id"

        metadata = None
        for raw in request.headers.getall("x-codex-turn-metadata", []):
            candidate = _strict_response_json(raw.encode("utf-8"))
            if not isinstance(candidate, dict):
                return None, "invalid_session_metadata"
            for field in ("session_id", "thread_id", "forked_from_thread_id"):
                if field in candidate:
                    _session_uuid(candidate[field])
            if metadata is not None and candidate != metadata:
                return None, "conflicting_session_metadata"
            metadata = candidate

        if metadata is not None:
            metadata_session = metadata.get("session_id")
            metadata_thread = metadata.get("thread_id")
            if (thread_id is not None and metadata_thread is not None
                    and thread_id != metadata_thread):
                return None, "conflicting_thread_id"
            if metadata_session is not None and metadata_session != session_id:
                # The verified native fork shape is a root: session == thread.
                # Partial/legacy metadata and conflicting child roots must not
                # turn an unrelated cache/header ID into a selective allowance.
                if metadata_session == metadata_thread == thread_id:
                    return metadata_session, None
                return None, "conflicting_session_id"
        return session_id, None
    except (ValueError, TypeError, RecursionError):
        return None, "invalid_session_id"


def _request_parent_session(request: web.Request, session_id: str | None,
                            identity_error: str | None) -> str | None:
    """Read native fork context for display without changing admission identity.

    Only a coherent native root tuple establishes a fork. Real subagent
    requests (whose thread differs from their session) remain grouped exactly
    as before. Older native forks retain the source in the session/cache header
    but omit the explicit forked-from metadata field.
    """
    if identity_error is not None or session_id is None:
        return None
    raw = request.headers.get("x-codex-turn-metadata")
    thread = request.headers.get("thread-id") or request.headers.get("thread_id")
    if raw is None or thread != session_id:
        return None
    # _request_session already checked strict JSON, canonical UUIDs, aliases,
    # and repeated metadata headers before this helper is called.
    metadata = _strict_response_json(raw.encode("utf-8"))
    if not isinstance(metadata, dict) or not (
            metadata.get("session_id") == metadata.get("thread_id") == session_id):
        return None
    parent = metadata.get("forked_from_thread_id")
    if parent is None:
        parent = request.headers.get("session-id") or request.headers.get("session_id")
    return parent if parent and parent != session_id else None


@dataclass(eq=False)
class _Ticket:
    active: bool = False
    released: bool = False
    buffered: int = 0
    session_id: str | None = None
    identity_error: str | None = None
    bypass_pause: bool = False


class FreezeGateway:
    def __init__(self, config: GatewayConfig):
        self.config = config
        self._condition = asyncio.Condition()
        self._active = 0
        self._total = 0
        self._buffered_bytes = 0
        self._capacity = (config.max_inflight or config.initial_inflight) + config.max_pending
        self._ceiling = config.max_inflight or self._capacity
        self._initial_limit = min(config.initial_inflight, self._ceiling)
        self._current_limit = self._initial_limit
        self._admission_queue: list[_Ticket] = []
        self._tickets: set[_Ticket] = set()
        self._next_ramp_at: float | None = None
        self._idle_since: float | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._ramp_task: asyncio.Task[None] | None = None
        self._generation = 0
        self._instance_id = str(uuid.uuid4())
        self._closed = False
        self._session: aiohttp.ClientSession | None = None
        self._resumed_sessions: frozenset[str] = frozenset()
        # Parent session IDs are presentation context and never grant admission.
        # None records conflicting observations and suppresses unsafe grouping.
        self._session_parents: dict[str, str | None] = {}
        self._trigger_reason: str | None = None
        self._502_failures: deque[float] = deque()

    def status(self) -> dict[str, Any]:
        next_ramp = None
        if self._next_ramp_at is not None and self._loop is not None:
            next_ramp = max(0.0, self._next_ramp_at - self._loop.time())
        now = self._loop.time() if self._loop is not None else time.monotonic()
        cutoff = now - self.config.freeze_502_window
        while self._502_failures and self._502_failures[0] < cutoff:
            self._502_failures.popleft()
        sessions = {session_id: {"session_id": session_id, "active": 0, "waiting": 0}
                    for session_id in self._resumed_sessions}
        unidentified = {"active": 0, "waiting": 0, "identity_errors": {}}
        observed_admission = {}
        for ticket in self._tickets:
            counter = "active" if ticket.active else "waiting"
            if ticket.session_id is None:
                if not ticket.bypass_pause:
                    unidentified[counter] += 1
                    error = ticket.identity_error or "missing_session_id"
                    unidentified["identity_errors"][error] = unidentified["identity_errors"].get(error, 0) + 1
                continue
            selector = ticket.session_id
            row = sessions.setdefault(selector, {"session_id": selector, "active": 0, "waiting": 0})
            row[counter] += 1
            if not ticket.bypass_pause:
                observed_admission[selector] = observed_admission.get(selector, True) and self._admission_allowed(ticket)
        for row in sessions.values():
            parent = self._session_parents.get(row["session_id"])
            if parent:
                row.update(parent_session_id=parent, is_btw=True)
            admitted = observed_admission.get(
                row["session_id"], row["session_id"] in self._resumed_sessions)
            row["admission"] = "allowed" if admitted else "frozen"
            row["status"] = ("active" if row["active"] else
                             "waiting" if row["waiting"] and admitted else
                             "frozen" if row["waiting"] else "idle")
        # Retain relations for allowed idle conversations, without accumulating
        # every historical request seen by the long-running gateway.
        self._session_parents = {key: value for key, value in self._session_parents.items()
                                 if key in sessions}
        return {
            "service": "cfs",
            "paused": True,
            "admission_mode": "selective" if self._resumed_sessions else "frozen",
            "panel_resume_session": True,
            "gateway_instance": self._instance_id,
            "resumed_sessions": sorted(self._resumed_sessions),
            "sessions": [sessions[key] for key in sorted(sessions)],
            "unidentified_sessions": unidentified,
            "active": self._active,
            "waiting": self._total - self._active,
            "trigger_reason": self._trigger_reason,
            "freeze_http_statuses": sorted(FREEZE_HTTP_STATUSES),
            "freeze_502_threshold": self.config.freeze_502_threshold,
            "freeze_502_window": self.config.freeze_502_window,
            "recent_502_count": len(self._502_failures),
            "max_inflight": self.config.max_inflight,
            "current_limit": min(self._current_limit, self._ceiling),
            "initial_inflight": self._initial_limit,
            "ramp_step": self.config.ramp_step,
            "ramp_interval": self.config.ramp_interval,
            "idle_reset": self.config.idle_reset,
            "next_ramp_in_seconds": next_ramp,
            "admission_ceiling": self._ceiling,
            "max_pending": self.config.max_pending,
            "capacity": self._capacity,
            "resume_generation": self._generation,
            "buffered_bytes": self._buffered_bytes,
            "max_buffered_bytes": self.config.max_buffered_bytes,
        }

    async def pause(self) -> dict[str, Any]:
        async with self._condition:
            self._freeze_locked("manual")
            return self.status()

    async def resume(self, session_ids: list[str] | None = None, *,
                     panel_confirmation: tuple[str, int] | None = None,
                     panel_session: str | None = None) -> dict[str, Any]:
        async with self._condition:
            if self._closed:
                raise ValueError("The gateway is shutting down.")
            if panel_confirmation is not None:
                if (panel_session is None or
                        panel_confirmation != (self._instance_id, self._generation)):
                    raise ValueError("Gateway admission changed. No sessions were resumed.")
                if not any(ticket.session_id == panel_session and not self._admission_allowed(ticket)
                           for ticket in self._tickets):
                    raise ValueError("The selected session is no longer frozen.")
                session_ids = sorted(self._resumed_sessions | {panel_session})
            if not isinstance(session_ids, list) or not 1 <= len(session_ids) <= MAX_RESUMED_SESSIONS:
                raise ValueError(f"Provide 1 to {MAX_RESUMED_SESSIONS} session IDs.")
            selected = frozenset(_session_uuid(value) for value in session_ids)
            recovering = not self._resumed_sessions
            self._generation += 1
            if recovering:
                self._current_limit = self._initial_limit
                self._next_ramp_at = None
            self._502_failures.clear()
            self._resumed_sessions = selected
            self._trigger_reason = "manual_selective"
            self._refresh_ramp_locked()
            self._condition.notify_all()
            return self.status()

    async def _clear_502_failures(self, generation: int, ticket: _Ticket) -> None:
        async with self._condition:
            # Only completed work from the current admission generation can
            # establish recovery. Late success must not erase a frozen window.
            if generation == self._generation and self._admission_allowed(ticket):
                self._502_failures.clear()

    async def _should_freeze_502(self, generation: int) -> bool:
        """Record a current-generation upstream 502 and test its threshold."""
        async with self._condition:
            # A request admitted before a manual resume may finish late. Do not
            # let that old attempt consume the new generation's 502 budget.
            if generation != self._generation:
                return False
            now = asyncio.get_running_loop().time()
            cutoff = now - self.config.freeze_502_window
            while self._502_failures and self._502_failures[0] < cutoff:
                self._502_failures.popleft()
            self._502_failures.append(now)
            return len(self._502_failures) >= self.config.freeze_502_threshold

    async def _reserve(self, session_id: str | None = None,
                       identity_error: str | None = None, *, bypass_pause: bool = False,
                       parent_session_id: str | None = None) -> _Ticket:
        async with self._condition:
            if self._closed:
                raise web.HTTPServiceUnavailable(text="Gateway is shutting down.\n")
            if self._total >= self._capacity:
                raise web.HTTPTooManyRequests(text="Local gateway pending capacity reached.\n")
            now = asyncio.get_running_loop().time()
            if (self._total == 0 and self._idle_since is not None
                    and now - self._idle_since >= self.config.idle_reset):
                self._current_limit = self._initial_limit
                self._next_ramp_at = None
            self._idle_since = None
            self._total += 1
            ticket = _Ticket(session_id=session_id, identity_error=identity_error,
                             bypass_pause=bypass_pause)
            self._tickets.add(ticket)
            if session_id and parent_session_id and identity_error is None:
                if session_id not in self._session_parents:
                    self._session_parents[session_id] = parent_session_id
                elif self._session_parents[session_id] != parent_session_id:
                    self._session_parents[session_id] = None
            return ticket

    def _admission_allowed(self, ticket: _Ticket) -> bool:
        if ticket.bypass_pause:
            return True
        return ticket.identity_error is None and ticket.session_id in self._resumed_sessions

    def _first_eligible(self) -> _Ticket | None:
        return next((item for item in self._admission_queue if self._admission_allowed(item)), None)

    async def _acquire(self, ticket: _Ticket, bypass_pause: bool = False) -> int:
        async with self._condition:
            ticket.bypass_pause = bypass_pause
            self._admission_queue.append(ticket)
            self._refresh_ramp_locked()
            self._condition.notify_all()
            try:
                while not self._closed:
                    if (self._active < min(self._current_limit, self._ceiling)
                            and self._first_eligible() is ticket):
                        break
                    await self._condition.wait()
                if self._closed:
                    raise web.HTTPServiceUnavailable(text="Gateway is shutting down.\n")
                ticket.active = True
                self._active += 1
                return self._generation
            finally:
                self._admission_queue.remove(ticket)
                self._refresh_ramp_locked()
                self._condition.notify_all()

    def _refresh_ramp_locked(self) -> None:
        # Count admission waiters, not requests still uploading a body. Keep
        # the interval running across transient slot releases while a backlog
        # remains, so short successful requests can also increase throughput.
        if (self._closed or self._current_limit >= self._ceiling
                or self._first_eligible() is None):
            self._next_ramp_at = None
        elif self._next_ramp_at is None:
            self._next_ramp_at = asyncio.get_running_loop().time() + self.config.ramp_interval

    async def _ramp_loop(self) -> None:
        async with self._condition:
            while not self._closed:
                self._refresh_ramp_locked()
                if self._next_ramp_at is None:
                    await self._condition.wait()
                    continue
                remaining = self._next_ramp_at - asyncio.get_running_loop().time()
                if remaining > 0:
                    try:
                        await asyncio.wait_for(self._condition.wait(), timeout=remaining)
                    except asyncio.TimeoutError:
                        pass
                    continue
                self._current_limit = min(
                    self._ceiling, self._current_limit + self.config.ramp_step)
                # Start a new interval from now. Delayed loop execution never
                # banks missed intervals or releases several increments at once.
                self._next_ramp_at = None
                self._refresh_ramp_locked()
                self._condition.notify_all()

    def _freeze_locked(self, reason: str) -> None:
        self._generation += 1
        self._resumed_sessions = frozenset()
        self._next_ramp_at = None
        self._trigger_reason = reason
        self._condition.notify_all()

    async def _release_attempt(self, ticket: _Ticket, status_code: int) -> None:
        async with self._condition:
            self._freeze_locked(f"upstream_http_{status_code}")
            if ticket.active:
                ticket.active = False
                self._active -= 1
            self._refresh_ramp_locked()
            self._condition.notify_all()

    async def _release(self, ticket: _Ticket) -> None:
        async with self._condition:
            if not ticket.released:
                if ticket.active:
                    self._active -= 1
                ticket.active = False
                ticket.released = True
                self._total -= 1
                self._tickets.discard(ticket)
                selector = ticket.session_id
                if (selector not in self._resumed_sessions
                        and not any(other.session_id == selector for other in self._tickets)):
                    self._session_parents.pop(selector, None)
                self._buffered_bytes -= ticket.buffered
                ticket.buffered = 0
                if self._total == 0:
                    self._idle_since = asyncio.get_running_loop().time()
                self._refresh_ramp_locked()
                self._condition.notify_all()

    async def _read_body(self, request: web.Request, ticket: _Ticket) -> bytes:
        chunks = []
        async for chunk in request.content.iter_chunked(64 * 1024):
            size = len(chunk)
            if ticket.buffered + size > self.config.max_request_bytes:
                raise web.HTTPRequestEntityTooLarge(
                    max_size=self.config.max_request_bytes, actual_size=ticket.buffered + size)
            # No await separates the check and accounting; handlers run in the
            # same event loop. Accepted bytes stay charged until handler exit.
            if self._buffered_bytes + size > self.config.max_buffered_bytes:
                raise web.HTTPTooManyRequests(text="Local gateway buffered body limit reached.\n")
            self._buffered_bytes += size
            ticket.buffered += size
            chunks.append(chunk)
        return b"".join(chunks)

    def _decode_request_body(self, request: web.Request, body: bytes) -> bytes:
        """Inspect a bounded decoded copy, preserving the original wire body.

        Decoding and parsing do not await, so at most one decoded request exists
        at once, in addition to the aggregate budget for retained wire bodies.
        """
        limit = self.config.max_request_bytes
        encoding = request.headers.get("Content-Encoding", "identity").strip().lower()
        decoded = body
        try:
            if encoding == "gzip":
                with gzip.GzipFile(fileobj=io.BytesIO(body)) as source:
                    decoded = source.read(limit + 1)
            elif encoding == "deflate":
                decoder = zlib.decompressobj()
                try:
                    decoded = decoder.decompress(body, limit + 1)
                except zlib.error:
                    # Some HTTP implementations send raw RFC1951 deflate.
                    decoder = zlib.decompressobj(-zlib.MAX_WBITS)
                    decoded = decoder.decompress(body, limit + 1)
                if len(decoded) <= limit and not decoder.eof:
                    raise ValueError("incomplete compressed body")
            elif encoding == "zstd":
                parameters = zstandard.get_frame_parameters(body)
                unknown = {zstandard.CONTENTSIZE_UNKNOWN, zstandard.CONTENTSIZE_ERROR}
                if ((parameters.content_size not in unknown and parameters.content_size > limit)
                        or parameters.window_size > max(1024, limit)):
                    raise web.HTTPRequestEntityTooLarge(max_size=limit, actual_size=limit + 1)
                # The installed zstandard API passes this value to libzstd's
                # byte-sized ZSTD_DCtx_setMaxWindowSize (despite older docs).
                decoder = zstandard.ZstdDecompressor(max_window_size=max(1024, limit))
                with decoder.stream_reader(io.BytesIO(body), read_across_frames=True) as source:
                    decoded = source.read(limit + 1)
            elif encoding not in {"", "identity"}:
                decoded = b""  # Unknown encoding: use only an explicit Accept hint.
        except (OSError, EOFError, ValueError, zlib.error, zstandard.ZstdError):
            raise web.HTTPBadRequest(text="Invalid compressed request body.\n") from None
        if len(decoded) > limit:
            raise web.HTTPRequestEntityTooLarge(max_size=limit, actual_size=len(decoded))
        return decoded

    def _inspect_streaming(self, request: web.Request, body: bytes, *,
                           decoded: bytes | None = None) -> bool:
        if decoded is None:
            decoded = self._decode_request_body(request, body)
        # Compact responses are always unary, even if Accept requests SSE.
        if request.path.endswith("/compact"):
            return False
        try:
            data = json.loads(decoded)
            if isinstance(data, dict) and isinstance(data.get("stream"), bool):
                return data["stream"]
        except (ValueError, RecursionError):
            pass
        return any(part.split(";", 1)[0].strip().lower() == "text/event-stream"
                   for part in request.headers.get("Accept", "").split(","))

    async def _start(self, app: web.Application) -> None:
        self._loop = asyncio.get_running_loop()
        if self._total == 0:
            self._idle_since = self._loop.time()
        connector = owner_connector(trusted_uids={os.getuid()}, limit=self._capacity + 2)
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=30),
            auto_decompress=False,
            trust_env=False,
            cookie_jar=aiohttp.DummyCookieJar(),
            connector=connector,
            skip_auto_headers={"Accept-Encoding", "Content-Type", "User-Agent"},
        )
        # aiohttp can retry disconnected reused connections for idempotent
        # methods. Disable that transport retry as well as application retries.
        self._session._retry_connection = False
        self._ramp_task = asyncio.create_task(self._ramp_loop(), name="cfs-ramp")

    async def _close(self, app: web.Application) -> None:
        async with self._condition:
            self._closed = True
            self._next_ramp_at = None
            self._condition.notify_all()
        if self._ramp_task is not None:
            self._ramp_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._ramp_task
        if self._session is not None:
            await self._session.close()

    def create_proxy_app(self) -> web.Application:
        tcp_client_uids = {os.getuid()}

        @web.middleware
        async def owner_only(request, handler):
            sock = request.transport.get_extra_info("socket") if request.transport else None
            if sock is None:
                raise web.HTTPForbidden()
            try:
                await asyncio.to_thread(verify_peer, sock, tcp_client_uids)
            except (OSError, ValueError):
                raise web.HTTPForbidden() from None
            return await handler(request)

        app = web.Application(
            middlewares=[owner_only],
            client_max_size=self.config.max_request_bytes,
            handler_args={"auto_decompress": False, "handler_cancellation": True},
        )

        async def health_handler(request: web.Request) -> web.Response:
            health = {"service": "cfs", "paused": True,
                      "admission_mode": "selective" if self._resumed_sessions else "frozen"}
            return web.json_response(health, headers={"Cache-Control": "no-store"})
        app.router.add_get("/health", health_handler)
        app.router.add_route("*", "/{path:.*}", self.proxy)
        app.on_startup.append(self._start)
        app.on_cleanup.append(self._close)
        return app

    def create_control_app(self) -> web.Application:
        app = web.Application(client_max_size=8192)

        async def status_handler(request: web.Request) -> web.Response:
            async with self._condition:
                return web.json_response(self.status())

        async def pause_handler(request: web.Request) -> web.Response:
            return web.json_response(await self.pause())

        async def resume_handler(request: web.Request) -> web.Response:
            try:
                payload = await request.json()
                if not isinstance(payload, dict) or set(payload) != {"sessions"}:
                    raise ValueError("Expected an explicit list of session IDs.")
                return web.json_response(await self.resume(payload["sessions"]))
            except (ValueError, TypeError, RecursionError) as exc:
                return web.json_response({"error": str(exc)}, status=400)

        async def panel_resume_handler(request: web.Request) -> web.Response:
            fields = {"gateway_instance", "resume_generation", "session_id"}
            try:
                payload = await request.json()
                if (not isinstance(payload, dict) or set(payload) != fields
                        or not isinstance(payload["gateway_instance"], str)
                        or type(payload["resume_generation"]) is not int):
                    raise ValueError("Invalid panel confirmation")
                panel_session = _session_uuid(payload["session_id"])
            except (ValueError, TypeError, RecursionError):
                return web.json_response({"error": "Invalid panel confirmation"}, status=400)
            try:
                return web.json_response(await self.resume(
                    panel_confirmation=(payload["gateway_instance"], payload["resume_generation"]),
                    panel_session=panel_session))
            except ValueError as exc:
                return web.json_response({"error": str(exc)}, status=409)

        app.router.add_get("/status", status_handler)
        app.router.add_post("/pause", pause_handler)
        app.router.add_post("/resume-sessions", resume_handler)
        app.router.add_post("/resume-session-panel", panel_resume_handler)
        return app

    async def _wait_for_admission(
        self, request: web.Request, ticket: _Ticket, streaming: bool,
        downstream: web.StreamResponse | None, bypass_pause: bool = False,
    ) -> tuple[int, web.StreamResponse | None]:
        acquire = asyncio.create_task(self._acquire(ticket, bypass_pause))
        next_heartbeat = asyncio.get_running_loop().time() + self.config.heartbeat
        try:
            while True:
                now = asyncio.get_running_loop().time()
                delay = min(1.0, max(0.001, next_heartbeat - now)) if streaming else 1.0
                done, _ = await asyncio.wait({acquire}, timeout=delay)
                transport = request.transport
                if transport is None or transport.is_closing():
                    raise ConnectionResetError("downstream disconnected")
                if done:
                    return acquire.result(), downstream
                now = asyncio.get_running_loop().time()
                if streaming and now >= next_heartbeat:
                    if downstream is None:
                        downstream = web.StreamResponse(status=200, headers={
                            "Content-Type": "text/event-stream",
                            "Cache-Control": "no-cache",
                            "X-Accel-Buffering": "no",
                        })
                        await downstream.prepare(request)
                    # Codex times out while waiting for parsed SSE events;
                    # comments are discarded by its SSE parser and do not reset
                    # that deadline. Unknown valid JSON events reset the read
                    # timeout and are then ignored by its Responses decoder.
                    await downstream.write(
                        b'event: codex.freeze.keepalive\n'
                        b'data: {"type":"codex.freeze.keepalive"}\n\n')
                    next_heartbeat = now + self.config.heartbeat
        finally:
            if not acquire.done():
                acquire.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await acquire

    async def _sse_error(self, downstream: web.StreamResponse, status: int,
                         message: str, *, code: str | None = None) -> web.StreamResponse:
        payload = {
            "type": "response.failed", "status": status,
            "response": {
                "status": "failed",
                "error": {"type": "upstream_http_error",
                          "code": code or f"upstream_http_{status}", "message": message},
            },
        }
        # Codex recognizes response.failed; a generic event:error can be ignored
        # and become an uninformative incomplete-stream error. Keep the real
        # status/code: Codex's own configured retries remain its decision.
        await downstream.write(b"event: response.failed\ndata: " +
                               json.dumps(payload).encode("utf-8") + b"\n\n")
        await downstream.write_eof()
        return downstream

    @staticmethod
    async def _read_error_body(upstream: aiohttp.ClientResponse) -> bytes:
        # At most 64 KiB are buffered, even for a pathological error body.
        try:
            return await upstream.content.readexactly(ERROR_BODY_LIMIT)
        except asyncio.IncompleteReadError as error:
            return error.partial

    async def _forward_response(
        self, request: web.Request, upstream: aiohttp.ClientResponse,
        downstream: web.StreamResponse | None, *, ticket: _Ticket, success_generation: int | None = None,
    ) -> web.StreamResponse:
        if upstream.status >= 400:
            body = await self._read_error_body(upstream)
            if downstream is not None:
                return await self._sse_error(
                    downstream, upstream.status,
                    f"Upstream returned HTTP {upstream.status} after queueing.")
            return web.Response(status=upstream.status, body=body,
                                headers=_clean_headers(upstream.raw_headers))
        if downstream is None:
            headers = _clean_headers(upstream.raw_headers)
            downstream = web.StreamResponse(status=upstream.status, headers=headers)
            await downstream.prepare(request)
        elif upstream.status >= 300:
            return await self._sse_error(
                downstream, upstream.status,
                f"Upstream returned HTTP {upstream.status}; redirects are not followed.")
        elif upstream.headers.get("Content-Encoding", "identity").lower() != "identity":
            return await self._sse_error(
                downstream, 502, "Upstream ignored the uncompressed SSE request.")
        request["_freeze_upstream_started"] = True
        observer = None
        upstream_freeze = None
        # Inspect only identity-encoded bodies. Decompressing a second copy of
        # an arbitrary response would need a separate bounded decoder; lacking
        # inspectable evidence must never imply that generation recovered.
        if (success_generation is not None and 200 <= upstream.status < 300
                and upstream.headers.get("Content-Encoding", "identity").strip().lower()
                in {"", "identity"}):
            observer = _ResponseSuccessObserver(
                upstream.headers.get("Content-Type", ""),
                compact=request.path.endswith("/compact"))
            media_type = upstream.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
            if media_type == "text/event-stream":
                upstream_freeze = _UpstreamFreezeObserver()
        async for chunk in upstream.content.iter_chunked(64 * 1024):
            if observer is not None:
                observer.feed(chunk)
            if upstream_freeze is not None and upstream_freeze.feed(chunk):
                # The HTTP 200 stream may already contain output. Freeze
                # admission before forwarding the terminal event, without
                # releasing/requeueing this attempt or replaying partial work.
                assert success_generation is not None and upstream_freeze.status_code is not None
                async with self._condition:
                    self._freeze_locked(f"upstream_http_{upstream_freeze.status_code}")
            await downstream.write(chunk)
        await downstream.write_eof()
        if observer is not None and observer.finish():
            assert success_generation is not None
            await self._clear_502_failures(success_generation, ticket)
        return downstream

    async def proxy(self, request: web.Request) -> web.StreamResponse:
        freeze_eligible = request.method == "POST" and request.path in RESPONSE_PATHS
        # Read-only metadata stays available to clients before a session exists.
        # Every generation or other write requires an explicit session permit.
        metadata = (request.method in {"GET", "HEAD"} and request.path in {"/models", "/v1/models"}
                    and "Upgrade" not in request.headers)
        session_id, identity_error = _request_session(request)
        parent_session_id = _request_parent_session(request, session_id, identity_error)
        if not (freeze_eligible or metadata) or "Upgrade" in request.headers:
            raise web.HTTPNotFound()
        if freeze_eligible and identity_error:
            raise web.HTTPBadRequest(text="A consistent session UUID is required.\n")
        ticket = await self._reserve(session_id, identity_error, bypass_pause=metadata,
                                     parent_session_id=parent_session_id)
        downstream: web.StreamResponse | None = None
        try:
            try:
                async with asyncio.timeout(self.config.upload_timeout):
                    body = await self._read_body(request, ticket)
            except TimeoutError:
                error = web.HTTPRequestTimeout(text="Request upload timed out.\n")
                error.force_close()
                raise error from None
            streaming = False
            if freeze_eligible:
                streaming = self._inspect_streaming(request, body)
            headers = _clean_headers(request.raw_headers, request=True)
            if streaming:
                headers["Accept-Encoding"] = "identity"
            upstream = self.config.upstream.rstrip("/")
            target = URL(upstream + request.path, encoded=True).with_query(request.query)
            while True:
                generation, downstream = await self._wait_for_admission(
                    request, ticket, streaming, downstream, bypass_pause=metadata)
                assert self._session is not None
                try:
                    async with self._session.request(
                        request.method, target, data=body, headers=headers,
                        allow_redirects=False,
                    ) as response:
                        status = response.status
                        should_freeze = False
                        if freeze_eligible and status in FREEZE_HTTP_STATUSES:
                            should_freeze = (
                                status != 502
                                or await self._should_freeze_502(generation)
                            )
                        if should_freeze:
                            # No response bytes have been forwarded from this
                            # attempt. Stop all new admission before releasing it.
                            await self._release_attempt(ticket, status)
                            response.close()
                            continue
                        return await self._forward_response(
                            request, response, downstream, ticket=ticket,
                            success_generation=generation if freeze_eligible else None)
                except (aiohttp.ClientError, OSError, asyncio.TimeoutError) as error:
                    # No automatic network or partial-stream retries. Logging
                    # only the exception class avoids leaking URLs/credentials.
                    LOG.warning("upstream transport failed: %s", type(error).__name__)
                    if request.get("_freeze_upstream_started", False):
                        # A successful response may already have been prepared
                        # inside _forward_response. Close, never emit HTTP twice.
                        if request.transport is not None:
                            request.transport.close()
                        raise ConnectionResetError("upstream stream interrupted") from None
                    if downstream is not None:
                        return await self._sse_error(downstream, 502, "Upstream connection failed.")
                    raise web.HTTPBadGateway(text="Upstream connection failed.\n") from None
        finally:
            await self._release(ticket)


async def serve(config: GatewayConfig) -> None:
    _private_directory(config.runtime_dir)
    lock_fd = os.open(config.runtime_dir / "gateway.lock",
                      os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(lock_fd)
        raise RuntimeError("another gateway is using this runtime directory") from None
    proxy_runner: web.AppRunner | None = None
    control_runner: web.AppRunner | None = None
    control_socket: socket.socket | None = None
    control_path = config.runtime_dir / "control.sock"
    socket_created = False
    try:
        gateway = FreezeGateway(config)
        proxy_runner = web.AppRunner(gateway.create_proxy_app(), access_log=None,
                                     handler_cancellation=True, shutdown_timeout=3)
        control_runner = web.AppRunner(gateway.create_control_app(), access_log=None,
                                       handler_cancellation=True, shutdown_timeout=3)
        await proxy_runner.setup()
        await control_runner.setup()
        if control_path.exists() or control_path.is_symlink():
            info = control_path.lstat()
            if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid():
                raise ValueError("refusing to replace a non-socket control path")
            control_path.unlink()
        # Bind and chmod before accepting clients. The containing directory is
        # private too, including during this brief socket creation interval.
        control_socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        control_socket.bind(str(control_path))
        socket_created = True
        control_path.chmod(0o600)
        control_socket.setblocking(False)
        await web.TCPSite(proxy_runner, config.listen_host, config.port).start()
        # Expose the control API only after the proxy listener has bound, so a
        # successful status request also proves HTTP startup succeeded.
        await web.SockSite(control_runner, control_socket).start()
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        try:
            await stop.wait()
        finally:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.remove_signal_handler(sig)
    finally:
        if proxy_runner is not None:
            await proxy_runner.cleanup()
        if control_runner is not None:
            await control_runner.cleanup()
        if control_socket is not None:
            control_socket.close()
        if socket_created:
            with contextlib.suppress(FileNotFoundError):
                control_path.unlink()
        os.close(lock_fd)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("serve", help="run the local proxy and Unix control socket")
    command.add_argument("--upstream", required=True, help="local HTTP backend URL")
    command.add_argument("--listen-host", default=GatewayConfig.listen_host)
    command.add_argument("--port", type=int, default=GatewayConfig.port)
    command.add_argument("--runtime-dir", type=Path, default=GatewayConfig.runtime_dir)
    command.add_argument("--max-inflight", type=int, default=GatewayConfig.max_inflight,
                         help="concurrency ceiling (0 grows up to request capacity)")
    command.add_argument("--initial-inflight", type=int, default=GatewayConfig.initial_inflight)
    command.add_argument("--ramp-step", type=int, default=1)
    command.add_argument("--ramp-interval", type=float, default=5.0)
    command.add_argument("--idle-reset", type=float, default=30.0)
    command.add_argument("--max-pending", type=int, default=128)
    command.add_argument("--heartbeat", type=float, default=15.0)
    command.add_argument("--max-request-bytes", type=int, default=32 * 1024 * 1024)
    command.add_argument("--max-buffered-bytes", type=int, default=256 * 1024 * 1024)
    command.add_argument("--freeze-502-threshold", type=int, default=3)
    command.add_argument("--freeze-502-window", type=float, default=30.0)
    args = vars(parser.parse_args())
    args.pop("command")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(serve(GatewayConfig(**args)))
    except (OSError, ValueError, RuntimeError) as error:
        # Exception arguments can include credential-bearing URLs. Keep startup
        # diagnostics generic; the exception type and local state are sufficient.
        LOG.error("gateway startup failed (%s)", type(error).__name__)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
