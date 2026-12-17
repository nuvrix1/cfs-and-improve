"""Terminal status monitor with explicit, guarded single-session resume controls."""

import asyncio
from collections import deque
import contextlib
import io
import math
import os
import re
import sys
import termios
import time
import tty
from uuid import UUID

import aiohttp

from cfs_display import SGR, cells, display_rows, print_status, terminal_text


CONTROL_ERRORS = (OSError, asyncio.TimeoutError, RuntimeError, ValueError, aiohttp.ClientError)
ESC = bytes([27])


class KeyParser:
    """Parse fragmented terminal keys; never interpret bracketed paste as controls."""

    def __init__(self):
        self.buffer = b""
        self.pasting = False
        self.escape_since = None

    def feed(self, data, now=None):
        now = time.monotonic() if now is None else now
        self.buffer += data
        events = []
        while self.buffer:
            if self.pasting:
                end = ESC + b"[201~"
                index = self.buffer.find(end)
                if index < 0:
                    # Retain a possible split closing delimiter, not the pasted text.
                    self.buffer = self.buffer[-(len(end) - 1):]
                    return events
                self.buffer = self.buffer[index + len(end):]
                self.pasting = False
                events.append("paste")
                continue
            if self.buffer.startswith(ESC):
                if len(self.buffer) == 1:
                    self.escape_since = now if self.escape_since is None else self.escape_since
                    break
                self.escape_since = None
                if self.buffer[1:2] in (b"[", b"O"):
                    end = next((index for index in range(2, len(self.buffer))
                                if 0x40 <= self.buffer[index] <= 0x7e), None)
                    if end is None:
                        if len(self.buffer) > 64:
                            self.buffer = b""
                            events.append("unknown")
                        break
                    sequence, self.buffer = self.buffer[:end + 1], self.buffer[end + 1:]
                    if sequence == ESC + b"[200~":
                        self.pasting = True
                        events.append("paste")
                    else:
                        events.append({ESC + b"[A": "up", ESC + b"OA": "up",
                                       ESC + b"[B": "down", ESC + b"OB": "down"}.get(sequence, "unknown"))
                    continue
                # Alt-key sequences are not bare confirmation keys.
                self.buffer = self.buffer[2:]
                events.append("cancel")
                continue
            value, self.buffer = self.buffer[0], self.buffer[1:]
            events.append({ord("q"): "quit", ord("Q"): "quit", 3: "quit", 4: "quit",
                           10: "enter", 13: "enter", ord("y"): "yes", ord("Y"): "yes",
                           ord("f"): "fold", ord("F"): "fold",
                           ord("p"): "pause", ord("P"): "pause",
                           ord("n"): "cancel", ord("N"): "cancel"}.get(value, "unknown"))
        return events

    def expire_escape(self, now=None):
        now = time.monotonic() if now is None else now
        if (self.buffer == ESC and self.escape_since is not None
                and now - self.escape_since >= 0.12):
            self.buffer, self.escape_since = b"", None
            return ["cancel"]
        return []


def canonical_id(value):
    try:
        return isinstance(value, str) and str(UUID(value)) == value
    except ValueError:
        return False


def admission_guard(result):
    """Only a recognized gateway snapshot may arm a resume confirmation."""
    if not isinstance(result, dict) or result.get("service") != "cfs":
        return None
    generation = result.get("resume_generation")
    allowed = result.get("resumed_sessions")
    instance = result.get("gateway_instance")
    atomic = result.get("panel_resume_session") is True
    if (type(generation) is not int or generation < 0
            or result.get("paused") is not True
            or result.get("admission_mode") not in ("frozen", "selective")
            or not isinstance(allowed, list) or not all(canonical_id(value) for value in allowed)
            or not atomic or not canonical_id(instance)):
        return None
    return generation, result["paused"], result["admission_mode"], tuple(sorted(set(allowed))), instance, atomic


class WatchSelection:
    def __init__(self, *, expand_btw=False):
        self.selected_id = None
        self.initialized = False
        self.confirmation = None
        self.message = ""
        self.expanded_btw = set()
        self.seen_btw = set()
        self.expand_new_btw = expand_btw

    @staticmethod
    def rows(result):
        return {row["session_id"]: row for row in (result or {}).get("sessions", [])
                if isinstance(row, dict) and canonical_id(row.get("session_id"))}

    def visible_rows(self, result):
        return {row["session_id"]: row
                for row in display_rows(result or {}, expanded_btw=self.expanded_btw)
                if canonical_id(row.get("session_id"))}

    def btw_target(self, result):
        rows = self.visible_rows(result)
        row = rows.get(self.selected_id, {})
        if row.get("btw_count"):
            return self.selected_id
        parent = row.get("parent_session_id") if row.get("is_btw") else None
        return parent if parent in rows else None

    def toggle_fold(self, result):
        target = self.btw_target(result)
        if target is None:
            return
        self.confirmation = None
        self.message = ""
        if target in self.expanded_btw:
            self.expanded_btw.remove(target)
        else:
            self.expanded_btw.add(target)
        if self.selected_id not in self.visible_rows(result):
            self.selected_id = target

    def update(self, result):
        parents = {row.get("parent_session_id") for row in self.rows(result).values()
                   if row.get("is_btw") and row.get("parent_session_id")}
        if self.expand_new_btw:
            self.expanded_btw.update(parents - self.seen_btw)
        self.seen_btw.update(parents)
        rows = self.visible_rows(result)
        if not self.initialized and rows:
            self.selected_id, self.initialized = next(iter(rows)), True
        if self.selected_id not in rows:
            if self.selected_id is not None:
                self.message = "Select another session."
            self.selected_id = None
        if self.confirmation and not self.valid_confirmation(result):
            self.confirmation = None
            self.message = "The queue changed. Select a session again."

    def move(self, result, direction):
        ids = list(self.visible_rows(result))
        self.confirmation = None
        self.message = ""
        if not ids:
            self.selected_id = None
        elif self.selected_id in ids:
            self.selected_id = ids[(ids.index(self.selected_id) + direction) % len(ids)]
        else:
            self.selected_id = ids[0 if direction > 0 else -1]

    def arm(self, result, batch):
        row = self.visible_rows(result).get(self.selected_id)
        if row is None:
            self.message = "Use the arrow keys to select a session."
            return
        if row.get("is_parent_placeholder"):
            self.toggle_fold(result)
            return
        if row.get("admission") != "frozen":
            return
        guard = admission_guard(result)
        if guard is None:
            self.message = "Check the gateway connection before resuming."
            return
        self.confirmation = (self.selected_id, guard, batch)
        self.message = ""

    def valid_confirmation(self, result):
        if self.confirmation is None:
            return False
        target, expected, _ = self.confirmation
        row = self.visible_rows(result).get(target)
        return bool(row and row.get("admission") == "frozen"
                    and admission_guard(result) == expected)


async def guarded_resume(fetch, resume_panel, confirmation):
    """Merge the selected session with the fresh manual allowlist."""
    target, expected, _ = confirmation
    fresh = await fetch()
    if not canonical_id(target):
        raise ValueError("Select a session to resume.")
    row = WatchSelection.rows(fresh).get(target)
    if (admission_guard(fresh) != expected or not row
            or row.get("admission") != "frozen"):
        return fresh, "The queue changed. Select a session again."
    allowed = {*fresh["resumed_sessions"], target}
    response = await resume_panel(target, fresh["gateway_instance"], fresh["resume_generation"])
    if response.get("conflict") is True:
        return None, "The queue changed. Select a session again."
    if (response.get("service") != "cfs"
            or response.get("paused") is not True or response.get("admission_mode") != "selective"
            or set(response.get("resumed_sessions", [])) != set(allowed)):
        raise RuntimeError("Unexpected resume result")
    return response, ""


def refresh_interval(value):
    seconds = float(value)
    if not math.isfinite(seconds) or not 0.1 <= seconds <= 3600:
        raise ValueError("Choose a refresh interval from 0.1 to 3600 seconds.")
    return seconds


def interactive_terminal():
    return (sys.stdin.isatty() and sys.stdout.isatty()
            and os.environ.get("TERM") != "dumb")


def clipped_line(line, width):
    """Clip by terminal cells while retaining only our renderer's SGR colors."""
    line = line.expandtabs(4)
    tokens = re.split(r"(\x1b\[[0-9;]*m)", line)
    plain = SGR.sub("", line)
    if cells(plain) <= width:
        return line
    remaining, output = max(0, width - 1), []
    for token in tokens:
        if token.startswith("\x1b["):
            output.append(token)
            continue
        for char in token:
            size = cells(char)
            if size > remaining:
                return "".join(output).rstrip() + "~\x1b[0m"
            output.append(char)
            remaining -= size
    return "".join(output)


class TerminalScreen:
    def __init__(self, stdin, stdout):
        self.stdin, self.stdout = stdin, stdout
        self.saved = None

    def __enter__(self):
        self.saved = termios.tcgetattr(self.stdin.fileno())
        try:
            tty.setcbreak(self.stdin.fileno(), termios.TCSANOW)
            self.stdout.write(chr(27) + "[?2004h")
            self.stdout.write("\x1b[?1049h\x1b[?25l\x1b[?7l")
            self.stdout.flush()
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise
        return self

    def __exit__(self, *_):
        try:
            self.stdout.write(chr(27) + "[?2004l")
            self.stdout.write("\x1b[0m\x1b[?7h\x1b[?25h\x1b[?1049l")
            self.stdout.flush()
        finally:
            if self.saved is not None:
                termios.tcsetattr(self.stdin.fileno(), termios.TCSANOW, self.saved)

    def size(self):
        size = os.get_terminal_size(self.stdout.fileno())
        return max(1, size.columns), max(1, size.lines)

    def draw(self, result, error, *, full, show_sessions, selection=None, message=""):
        columns, rows = self.size()
        # Leave the last column unused to avoid automatic wrap on older terminals.
        width = max(1, columns - 1)
        color = "NO_COLOR" not in os.environ and os.environ.get("TERM") != "dumb"
        if error:
            lines = ["Cannot reach the gateway. Check the runtime directory."]
        elif result is None:
            return columns, rows
        else:
            buffer = io.StringIO()
            with contextlib.redirect_stdout(buffer):
                print_status(result, full=full, show_sessions=show_sessions,
                             width=width, color=color,
                             selected_id=selection.selected_id if selection else None,
                             expanded_btw=selection.expanded_btw if selection else None)
            lines = buffer.getvalue().splitlines()
        if selection and selection.confirmation:
            footer = ["Allow " + selection.selected_id + "?", "y confirm   n cancel   p pause   q quit"]
        elif selection:
            footer = ["Up/Down select   Enter allow   f fold", "p pause   q quit"]
            if selection.message:
                footer.insert(0, terminal_text(selection.message, one_line=True))
        else:
            footer = ["q quit"]
        if message:
            footer.insert(0, terminal_text(message, one_line=True))
        footer = footer[-max(0, rows - 1):] if rows > 1 else []
        limit = max(0, rows - len(footer))
        # Keep the selected row visible when navigation goes below the viewport.
        selected_line = next((index for index, line in enumerate(lines)
                              if SGR.sub("", line).startswith("> ")), None)
        if selected_line is not None and selected_line >= max(1, limit - 2) and limit > 3:
            lines = lines[:1] + ["~"] + lines[selected_line:]
        if len(lines) > limit:
            hidden = len(lines) - max(0, limit - 1)
            lines = lines[:max(0, limit - 1)]
            if limit:
                lines.append(f"{hidden} more lines")
        lines = lines[:limit] + footer
        # Absolute cursor positions avoid scrolling even when the frame fills the screen.
        frame = "\x1b[H" + "".join(
            f"\x1b[{index};1H{clipped_line(line, width)}\x1b[0m\x1b[K"
            for index, line in enumerate(lines, 1)) + "\x1b[J"
        self.stdout.write(frame)
        self.stdout.flush()
        return columns, rows


async def watch_status(fetch, *, interval=1.0, full=False, show_sessions=True,
                       resume_panel=None, pause=None):
    """Watch continuously and require independent confirmation for sensitive actions."""
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    stdin, stdout = sys.stdin, sys.stdout
    descriptor = stdin.fileno()
    parser, keys = KeyParser(), deque()
    batch = 0
    selection = WatchSelection(expand_btw=full) if resume_panel and show_sessions else None
    rendered_confirmation, rendered_batch = None, 0
    pause_action = None
    action_message = ""

    async def pause_after_resume(ongoing):
        if ongoing is not None:
            await asyncio.gather(ongoing, return_exceptions=True)
        return await pause()

    def read_key():
        nonlocal batch
        value = os.read(descriptor, 1024)
        if not value:
            stop.set()
            return
        batch += 1
        events = parser.feed(value)
        # A packet containing paste/multiple keys can never confirm a mutation.
        only_yes = events == ["yes"]
        keys.extend((batch, key, only_yes) for key in events)
        if "quit" in events:
            stop.set()

    result, error, pending, action = None, False, None, None
    next_refresh = 0.0
    stop_task = asyncio.create_task(stop.wait())
    try:
        with TerminalScreen(stdin, stdout) as screen:
            loop.add_reader(descriptor, read_key)
            try:
                size = screen.draw(result, error, full=full, show_sessions=show_sessions,
                                   selection=selection)
                while not stop.is_set():
                    if pending is None and action is None and time.monotonic() >= next_refresh:
                        pending = asyncio.create_task(fetch())
                    tasks = {stop_task} | {task for task in (pending, action, pause_action)
                                          if task is not None}
                    ready, _ = await asyncio.wait(tasks, timeout=0.1,
                                                  return_when=asyncio.FIRST_COMPLETED)
                    if stop_task in ready:
                        break
                    changed = False
                    columns, rows = screen.size()
                    if (selection is not None and selection.confirmation
                            and (columns < 45 or rows < 8)):
                        selection.confirmation = None
                        selection.message = "Resize the terminal to 45 columns and 8 rows."
                        changed = True
                    if pending in ready:
                        try:
                            result, error = pending.result(), False
                        except CONTROL_ERRORS:
                            # Never leave a previous RUNNING/FROZEN state visible after a failure.
                            result, error = None, True
                        pending = None
                        next_refresh = time.monotonic() + interval
                        changed = True
                        if selection is not None:
                            selection.update(result)
                    if action in ready:
                        try:
                            fresh, selection.message = action.result()
                            if fresh is not None:
                                result, error = fresh, False
                        except CONTROL_ERRORS:
                            selection.message = "Check queue status before retrying."
                            result, error = None, True
                        action = None
                        next_refresh = 0.0
                        changed = True
                        keys.clear()
                    if pause_action in ready:
                        try:
                            result = pause_action.result()
                            error = False
                            if selection:
                                selection.update(result)
                        except CONTROL_ERRORS:
                            action_message = "Pause unconfirmed. Check queue status."
                        pause_action = None
                        # A read begun before pause can still report the old admission state.
                        if pending is not None:
                            pending.cancel()
                            await asyncio.gather(pending, return_exceptions=True)
                            pending = None
                        next_refresh = 0.0
                        changed = True
                        keys.clear()
                    for key in parser.expire_escape():
                        keys.append((batch, key, False))
                    while keys:
                        key_batch, key, only_yes = keys.popleft()
                        if key == "pause" and pause is not None and selection:
                            selection.confirmation = None
                            selection.message = ""
                            if pause_action is None:
                                pause_action = asyncio.create_task(pause_after_resume(action))
                                action_message = ""
                            changed = True
                            continue
                        if key == "paste":
                            if selection is not None:
                                selection.confirmation = None
                                changed = True
                            continue
                        if selection is None or action is not None:
                            continue
                        if key == "cancel":
                            selection.confirmation = None
                            selection.message = ""
                            changed = True
                        elif key == "fold":
                            selection.toggle_fold(result)
                            changed = True
                        elif selection.confirmation:
                            # Enter twice, repeats, pasted y, or y from the arming
                            # read are never accepted as confirmation.
                            if (key == "yes" and only_yes
                                    and key_batch > selection.confirmation[2]
                                    and selection.confirmation is rendered_confirmation
                                    and key_batch > rendered_batch
                                    and selection.valid_confirmation(result)):
                                confirmation = selection.confirmation
                                selection.confirmation = None
                                if pending is not None:
                                    pending.cancel()
                                    await asyncio.gather(pending, return_exceptions=True)
                                    pending = None
                                action = asyncio.create_task(guarded_resume(
                                    fetch, resume_panel, confirmation))
                                changed = True
                        elif key in ("up", "down"):
                            selection.move(result, -1 if key == "up" else 1)
                            changed = True
                        elif key == "enter":
                            columns, rows = screen.size()
                            if columns < 45 or rows < 8:
                                selection.message = "Resize the terminal to 45 columns and 8 rows."
                            elif not error and result is not None and pause_action is None:
                                action_message = ""
                                selection.arm(result, key_batch)
                            changed = True
                    if changed or screen.size() != size:
                        size = screen.draw(result, error, full=full, show_sessions=show_sessions,
                                           selection=selection, message=action_message)
                        if selection is not None and selection.confirmation is not rendered_confirmation:
                            rendered_confirmation, rendered_batch = selection.confirmation, batch
            finally:
                loop.remove_reader(descriptor)
    finally:
        # A dispatched pause must survive closing the dashboard.
        if pause_action is not None:
            await asyncio.gather(pause_action, return_exceptions=True)
        tasks = [task for task in (pending, action, pause_action, stop_task)
                 if task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    return 0
