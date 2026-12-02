"""Running a command from a widget handler and streaming its output into the page.

The Save and Next steps cards' "Run Forge here" and the Workplan page's run actions
use these. Like the rest of :mod:`cstar.wizard`, nothing here imports ``ipywidgets``.
"""

from __future__ import annotations

import asyncio
import re
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable


def _schedule_coroutine(coro):
    """Schedule a coroutine on the running loop (returns a Task), or run it to
    completion directly if there is no running loop. Mirrors
    ``cstar.applications.forge.executor._schedule_coroutine`` -- needed for seamless
    execution of async code (like streaming a subprocess) from a synchronous
    ipywidgets ``on_click`` handler, both inside and outside Jupyter.
    """
    try:
        return asyncio.get_running_loop().create_task(coro)
    except RuntimeError:
        return asyncio.run(coro)


_STREAM_READ_SIZE = 2**16  # bytes per subprocess read; also bounds the flush below
# A run whose child never emits a newline for a long stretch -- classically a
# ``\r``-redrawn progress bar (git clone, tqdm, download progress) -- would grow an
# unbounded "line". Flush an unterminated run once it reaches this so memory stays
# bounded and the log still updates. (This is also what a line-oriented reader could
# not survive: asyncio's StreamReader.readline() raises ValueError, "Separator is not
# found, and chunk exceed the limit", at its 64 KiB default -- the bug this avoids.)
_STREAM_MAX_LINE = 2**16
# The browser re-renders the whole log on every push, so cap how often one is sent.
_LOG_PUSH_INTERVAL_S = 0.5


def _drain_stream_buffer(
    buf: bytes, *, at_eof: bool = False
) -> tuple[list[str], bytes]:
    r"""Split accumulated subprocess bytes into display lines, returning
    ``(lines, remainder)``.

    Segments are cut on ``\r\n``, ``\r`` or ``\n`` and each terminator is normalised
    to a single trailing ``\n``, so ``\r``-only progress redraws surface as successive
    log lines instead of one ever-growing line. A lone trailing ``\r`` is held back in
    the remainder (unless at EOF) so a ``\r\n`` split across two reads is not mistaken
    for a bare ``\r`` plus a spurious blank line. When not at EOF, an unterminated
    remainder that reaches ``_STREAM_MAX_LINE`` is emitted as a partial line to keep
    memory bounded; at EOF any remainder is flushed.
    """
    held = b""
    if not at_eof and buf.endswith(b"\r"):
        buf, held = buf[:-1], b"\r"
    tokens = re.split(rb"(\r\n|\r|\n)", buf)
    remainder = tokens.pop() + held
    lines = [
        tokens[i].decode(errors="replace") + "\n" for i in range(0, len(tokens), 2)
    ]
    if at_eof:
        if remainder:
            lines.append(remainder.decode(errors="replace"))
        remainder = b""
    elif len(remainder) >= _STREAM_MAX_LINE:
        lines.append(remainder.decode(errors="replace"))
        remainder = b""
    return lines, remainder


def show_log_text(output: Any, text: str) -> None:
    """Show ``text`` as the whole content of the ``Output`` widget ``output``.

    The log is always ONE stdout stream output, so each update re-sends and
    re-renders it once. ``append_stdout`` would add a tuple entry per line, which
    the browser rebuilds one by one on every change. The log (fixed-height, see
    :func:`cstar.wizard.ui.components.run_log`) is shown only while it has text.
    """
    output.outputs = (
        ({"output_type": "stream", "name": "stdout", "text": text},) if text else ()
    )
    output.layout.display = "flex" if text else "none"


async def pump_stream(
    stream: Any,
    show: Callable[[str], None],
    *,
    interval: float = _LOG_PUSH_INTERVAL_S,
) -> None:
    """Read ``stream`` (an ``asyncio.StreamReader``) to EOF, calling ``show`` with
    the whole log so far.

    The first output is shown at once, then at most once per ``interval``; text
    still pending when the child goes quiet is shown when the interval runs out,
    not at the next chunk. One read stays pending across those waits, so no bytes
    are lost to a cancelled read. Nothing is shown if the child prints nothing.
    A widget given every line separately would grow an entry per line and make the
    browser rebuild the full list on each one (see :func:`show_log_text`).
    """
    loop = asyncio.get_running_loop()
    lines: list[str] = []
    buf = b""
    shown = 0  # number of lines the last ``show`` call included
    last_push = 0.0
    read: asyncio.Future[bytes] | None = None

    def push() -> None:
        nonlocal shown, last_push
        show("".join(lines))
        shown = len(lines)
        last_push = loop.time()

    try:
        while True:
            if read is None:
                read = asyncio.ensure_future(stream.read(_STREAM_READ_SIZE))
            if shown < len(lines):
                remaining = last_push + interval - loop.time()
                if remaining <= 0:
                    push()
                    continue
                done, _ = await asyncio.wait({read}, timeout=remaining)
                if not done:
                    push()
                    continue
            chunk = await read
            read = None
            if not chunk:
                break
            new, buf = _drain_stream_buffer(buf + chunk)
            lines.extend(new)
            if new and shown == 0:
                push()
    finally:
        # ``show`` raising, or the caller being cancelled, must not leave a read
        # running on the child's pipe
        if read is not None and not read.done():
            read.cancel()
    new, buf = _drain_stream_buffer(buf, at_eof=True)
    lines.extend(new)
    if shown < len(lines):
        push()
