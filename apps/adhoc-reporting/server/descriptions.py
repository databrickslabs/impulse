"""Readable channel descriptions. Descriptions are normally plain text; MDF4 XML comments are an exception."""

import html
import json
import re

MAX_LENGTH = 300
_XML_START = re.compile(r"\s*<[A-Za-z?!]")
_CDATA = re.compile(r"<!\[CDATA\[(.*?)\]\]>", re.DOTALL)
_TX = re.compile(r"<(?:\w+:)?TX\b[^>]*?(?:/>|>(.*?)(?:</(?:\w+:)?TX>|\Z))", re.DOTALL | re.IGNORECASE)
_MDF_COMMENT = re.compile(r"<(?:\w+:)?CNcomment\b", re.IGNORECASE)
_TAG = re.compile(r"<[^>]*>")


def shorten(value: str, limit: int) -> str:
    return value if len(value) <= limit else value[: limit - 1].rstrip() + "…"


def _xml_text(raw: str) -> str:
    """Text of an XML description: the TX text of an MDF4 comment, else the XML without its tags."""
    raw = _CDATA.sub(lambda m: html.escape(m.group(1)), raw)
    found = _TX.search(raw)
    if found:
        return _TAG.sub(" ", found.group(1) or "")
    return "" if _MDF_COMMENT.search(raw) else _TAG.sub(" ", raw)


def text(raw: str | None) -> str:
    """Readable text of a description: plain text (the normal case) as is, XML such as an MDF4 comment as its text."""
    if not raw:
        return ""
    readable = html.unescape(_xml_text(raw)) if _XML_START.match(raw) else raw
    return shorten(" ".join(readable.split()), MAX_LENGTH)


def best(candidates: str | None) -> str:
    """The longest readable text among a channel's distinct raw descriptions, given as a JSON array."""
    texts = [text(c) for c in json.loads(candidates)] if candidates else []
    return max(texts, key=lambda t: (len(t), t), default="")
