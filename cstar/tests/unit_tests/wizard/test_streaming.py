"""Tests for running a command from the wizard and streaming its output
(cstar.wizard.streaming).
"""

import asyncio
from types import SimpleNamespace

from cstar.wizard.streaming import (
    _STREAM_MAX_LINE,
    _drain_stream_buffer,
    pump_stream,
    show_log_text,
)


class _ChunkStream:
    """A stream that returns ``chunks`` at once, then (optionally) blocks on
    ``gate`` before reporting EOF.
    """

    def __init__(self, chunks: list[bytes], gate: asyncio.Event | None = None):
        self._chunks = list(chunks)
        self._gate = gate

    async def read(self, _n: int = -1) -> bytes:
        if self._chunks:
            return self._chunks.pop(0)
        if self._gate is not None:
            await self._gate.wait()
        return b""


class _Output:
    def __init__(self) -> None:
        self.outputs: tuple = ()
        self.layout = SimpleNamespace(display="none")


def test_drain_stream_buffer_crlf_split_across_reads():
    r"""A \r\n straddling a read boundary is one line break, not \r + blank line:
    the trailing \r is held back for the next chunk.
    """
    lines, rem = _drain_stream_buffer(b"abc\ndef\r")
    assert lines == ["abc\n"]
    assert rem == b"def\r"  # \r held, not emitted as a terminator yet
    lines2, rem2 = _drain_stream_buffer(rem + b"\nghi")
    assert lines2 == ["def\n"]  # the held \r + \n = a single CRLF break
    assert rem2 == b"ghi"


def test_drain_stream_buffer_mixed_terminators_and_eof():
    r"""\r, \n and \r\n all cut lines (normalised to \n); EOF flushes the
    unterminated remainder.
    """
    lines, rem = _drain_stream_buffer(b"a\rb\nc\r\nd")
    assert lines == ["a\n", "b\n", "c\n"]
    assert rem == b"d"
    flushed, rem2 = _drain_stream_buffer(rem, at_eof=True)
    assert flushed == ["d"]  # no trailing newline added at EOF
    assert rem2 == b""


def test_drain_stream_buffer_flushes_unterminated_run_at_the_limit():
    """A run with no terminator is emitted once it reaches the limit, so a giant
    line never accumulates unbounded.
    """
    lines, rem = _drain_stream_buffer(b"x" * (_STREAM_MAX_LINE - 1))
    assert (lines, len(rem)) == ([], _STREAM_MAX_LINE - 1)
    lines, rem = _drain_stream_buffer(b"x" * _STREAM_MAX_LINE)
    assert [len(line) for line in lines] == [_STREAM_MAX_LINE]
    assert rem == b""


def test_show_log_text_sets_one_stream_output_and_shows_the_log():
    out = _Output()
    show_log_text(out, "a\nb\n")
    assert out.outputs == (
        {"output_type": "stream", "name": "stdout", "text": "a\nb\n"},
    )
    assert out.layout.display == "flex"
    show_log_text(out, "")
    assert out.outputs == ()
    assert out.layout.display == "none"


async def test_pump_stream_shows_first_output_then_final_only():
    shown: list[str] = []
    stream = _ChunkStream([f"line {i}\n".encode() for i in range(50)])
    await pump_stream(stream, shown.append, interval=1000)
    assert len(shown) == 2
    assert shown[0] == "line 0\n"
    assert shown[-1] == "".join(f"line {i}\n" for i in range(50))


async def test_pump_stream_pushes_pending_text_when_the_interval_runs_out():
    shown: list[str] = []
    gate = asyncio.Event()
    stream = _ChunkStream([b"one\n", b"two\n"], gate)
    task = asyncio.create_task(pump_stream(stream, shown.append, interval=0.01))
    await asyncio.sleep(0.2)
    assert shown[-1] == "one\ntwo\n"  # shown while the read is still pending
    assert not task.done()
    gate.set()
    await asyncio.wait_for(task, timeout=5)
    assert shown[-1] == "one\ntwo\n"


async def test_pump_stream_shows_nothing_for_a_silent_child():
    shown: list[str] = []
    await pump_stream(_ChunkStream([]), shown.append, interval=0.01)
    assert shown == []
