"""A tiny Fortran-namelist reader: &GROUP ... / with key = value, enough for dt and the logicals the tool needs."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import os

Namelist = dict[str, dict[str, Any]]

_KEY = re.compile(r"(?<![\w%])([A-Za-z_]\w*)\s*=")
_NUMBER = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)([eEdD][+-]?\d+)?$")


def _mask_quotes(text: str) -> str:
    """Text with every character inside quotes replaced by 'x' (same length), to find structure outside strings."""
    out, q = [], None
    for ch in text:
        if q:
            out.append("x" if ch != q else ch)
            q = None if ch == q else q
        else:
            out.append(ch)
            q = ch if ch in "'\"" else None
    return "".join(out)


def _strip_comments(text: str) -> str:
    lines = []
    for line in text.splitlines():
        masked = _mask_quotes(line)
        cut = masked.find("!")
        lines.append(line if cut < 0 else line[:cut])
    return "\n".join(lines)


def _parse_scalar(text: str) -> Any:
    t = text.strip()
    if len(t) >= 2 and t[0] in "'\"" and t[-1] == t[0]:
        return t[1:-1].replace(t[0] * 2, t[0])
    if t.lower() in (".true.", ".false."):
        return t.lower() == ".true."
    if _NUMBER.match(t):
        v = float(re.sub(r"[dD]", "e", t))
        return int(v) if re.match(r"^[+-]?\d+$", t) else v
    return t


def _parse_value(text: str) -> Any:
    text = text.strip().rstrip(",").strip()
    masked = _mask_quotes(text)
    parts, last = [], 0
    for m in re.finditer(",", masked):
        parts.append(text[last : m.start()])
        last = m.end()
    parts.append(text[last:])
    vals = [_parse_scalar(p) for p in parts if p.strip()]
    return vals[0] if len(vals) == 1 else vals


def read_namelist(path: str | os.PathLike[str]) -> Namelist:
    """{group: {key: value}}, group and key names lower case; later repeats of a key win."""
    with open(path) as f:
        text = _strip_comments(f.read())
    masked = _mask_quotes(text)
    groups: Namelist = {}
    for m in re.finditer(r"&\s*(\w+)", masked):
        name = m.group(1).lower()
        if name == "end":
            continue
        end = masked.find("/", m.end())
        end_kw = re.search(r"&\s*end\b", masked[m.end() :], re.IGNORECASE)
        stops = [x for x in (end, m.end() + end_kw.start() if end_kw else -1) if x >= 0]
        stop = min(stops) if stops else len(text)
        body, bmask = text[m.end() : stop], masked[m.end() : stop]
        keys = list(_KEY.finditer(bmask))
        g = groups.setdefault(name, {})
        for i, km in enumerate(keys):
            vend = keys[i + 1].start() if i + 1 < len(keys) else len(body)
            g[km.group(1).lower()] = _parse_value(body[km.end() : vend])
    return groups


def get(nl: Namelist, group: str, key: str, default: Any = None) -> Any:
    """nl[group][key] (case-insensitive) or default when the group or the key is absent."""
    return nl.get(group.lower(), {}).get(key.lower(), default)
