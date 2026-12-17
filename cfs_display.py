"""Render queue counts and session IDs without consulting client files."""

import os
import re
import shutil
import sys
import unicodedata

try:
    from wcwidth import wcwidth
except ImportError:
    def wcwidth(char):
        if unicodedata.combining(char) or unicodedata.category(char) == "Cf":
            return 0
        return 2 if unicodedata.east_asian_width(char) in {"W", "F"} else 1


SGR = re.compile(r"\x1b\[[0-9;]*m")


def display_rows(result, *, expanded_btw=()):
    """Nest child sessions for display. Missing parents are inert anchors."""
    sessions = result.get("sessions", [])
    by_id = {row["session_id"]: row for row in sessions}
    parents = {}
    for row in sessions:
        parent = row.get("parent_session_id")
        if row.get("is_btw") and parent and parent != row["session_id"]:
            parents[row["session_id"]] = parent
    # Malformed/cyclic relationships must not hide real gateway sessions.
    for child in list(parents):
        seen, current = {child}, parents[child]
        while current in parents and current not in seen:
            seen.add(current)
            current = parents[current]
        if current in seen:
            parents.pop(child)
    children, roots = {}, []
    for row in sessions:
        parent = parents.get(row["session_id"])
        if parent:
            children.setdefault(parent, []).append(row)
            if parent not in by_id:
                anchor = {"session_id": parent, "is_parent_placeholder": True}
                by_id[parent] = anchor
                roots.append(anchor)
        else:
            roots.append(row)
    visible = []

    def append(row, depth=0):
        nested = children.get(row["session_id"], [])
        if nested or depth:
            row = {**row, "display_depth": depth}
        if nested:
            row.update(btw_count=len(nested),
                       btw_expanded=expanded_btw is None or row["session_id"] in expanded_btw)
        visible.append(row)
        if nested and row["btw_expanded"]:
            for child in nested:
                append(child, depth + 1)

    for row in roots:
        append(row)
    return visible


def terminal_text(value, *, one_line=False):
    text = str(value)
    if one_line:
        text = " ".join(text.split())
    return "".join(
        char if (char in "\n\t" or (unicodedata.category(char) not in {"Cc", "Cs"}
                 and char not in "\u061c\u200e\u200f\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069"))
        else f"\\u{ord(char):04x}" for char in text)


def cells(text):
    return sum(max(0, wcwidth(char)) for char in text)


def paint_terminal(text, code, *, color):
    return f"\033[{code}m{text}\033[0m" if color else text


def print_status(result, *, full=False, show_sessions=True, width=None, color=None,
                 selected_id=None, expanded_btw=None):
    width = width or shutil.get_terminal_size((96, 24)).columns
    if color is None:
        color = sys.stdout.isatty() and os.environ.get("TERM") != "dumb" and "NO_COLOR" not in os.environ
    if expanded_btw is None and not full:
        expanded_btw = ()
    mode = "Selective" if result["admission_mode"] == "selective" else "Paused"
    print(f"{mode}   active {result['active']}   queued {result['waiting']}   limit {result['current_limit']}")
    reason = result.get("trigger_reason")
    if reason and reason.startswith("upstream_http_"):
        print("Upstream HTTP " + terminal_text(reason.rsplit("_", 1)[-1], one_line=True))
    if full:
        print(f"Capacity {result['capacity']}   buffered {result['buffered_bytes']} bytes")
    if not show_sessions:
        return
    for row in display_rows(result, expanded_btw=expanded_btw):
        selected = selected_id == row["session_id"]
        marker = "> " if selected else "  "
        branch = "  " * min(4, row.get("display_depth", 0))
        session = terminal_text(row["session_id"], one_line=True)
        toggle = ""
        if row.get("btw_count"):
            toggle = " [-]" if row["btw_expanded"] else f" [+{row['btw_count']}]"
        heading = marker + branch + session + toggle
        status = "Parent"
        if not row.get("is_parent_placeholder"):
            state = "Paused" if row["admission"] == "frozen" else "Allowed"
            status = f"{state}   active {row['active']}   queued {row['waiting']}"
        print(paint_terminal(heading, "1;36", color=color and selected), end="")
        if cells(heading) + cells(status) + 3 <= width:
            print("   " + status)
        else:
            print("\n  " + status)
