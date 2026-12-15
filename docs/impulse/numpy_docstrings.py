"""pydoc-markdown processor that renders NumPy-style docstrings as Markdown."""

import collections
import dataclasses
import re
import textwrap

import docspec
from pydoc_markdown.interfaces import Processor, Resolver

# Sections whose entries are ``name : type`` lines followed by an indented description.
_ENTRY_SECTIONS = {
    "Parameters": "Arguments",
    "Other Parameters": "Other Arguments",
    "Attributes": "Attributes",
    "Returns": "Returns",
    "Yields": "Yields",
    "Raises": "Raises",
    "Warns": "Warns",
    "Values": "Values",
}
# Entry sections whose entries may be a bare type without a name.
_TYPE_ONLY_SECTIONS = ("Returns", "Yields", "Raises", "Warns")

_HEADER_RE = re.compile(r"^[A-Z][A-Za-z ]*$")
_UNDERLINE_RE = re.compile(r"^-{3,}$")
_ROLE_RE = re.compile(r":(?:py:)?[a-z]+:`(?P<target>[^`]+)`")
_WORD_RE = re.compile(r"[A-Za-z0-9_]+")


def _role_name(match: re.Match) -> str:
    """Return the displayed name of a Sphinx role such as :meth:`~a.B.c`."""
    target = match.group("target")
    titled = re.fullmatch(r"(?P<title>.+?)\s*<(?P<ref>[^>]+)>", target)
    if titled:
        return titled.group("title")
    target = target.lstrip("!")
    if target.startswith("~"):
        target = target[1:].rsplit(".", 1)[-1]
    return target


def _roles(text: str) -> str:
    """Render Sphinx roles as inline code."""
    return _ROLE_RE.sub(lambda m: f"`{_role_name(m)}`", text)


def _plain(text: str) -> str:
    """Strip roles and backticks, for text that is wrapped in a code span."""
    return _ROLE_RE.sub(_role_name, text).replace("`", "").strip()


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip())


def _content_indent(line: str) -> int:
    """Indentation of a line's text, past a list marker such as ``- `` or ``1. ``."""
    marker = re.match(r"\s*(?:[-*+]|\d+[.)])\s+", line)
    return marker.end() if marker else _indent(line)


def _split_sections(lines: list[str]) -> list[tuple[str | None, list[str]]]:
    """Split docstring lines into (title, body) pairs; the preamble has no title."""
    sections: list[tuple[str | None, list[str]]] = [(None, [])]
    i = 0
    while i < len(lines):
        line = lines[i]
        if (
            i + 1 < len(lines)
            and _HEADER_RE.match(line.strip())
            and _UNDERLINE_RE.match(lines[i + 1].strip())
        ):
            sections.append((line.strip(), []))
            i += 2
            continue
        sections[-1][1].append(line)
        i += 1
    return sections


def _strip_blank(lines: list[str]) -> list[str]:
    """Drop leading and trailing blank lines."""
    while lines and not lines[0].strip():
        lines = lines[1:]
    while lines and not lines[-1].strip():
        lines = lines[:-1]
    return lines


def _dedent(lines: list[str]) -> list[str]:
    """Remove common indentation and surrounding blank lines."""
    return _strip_blank(textwrap.dedent("\n".join(lines)).split("\n"))


def _render_text(lines: list[str]) -> list[str]:
    """Render free text: fence ReST literal blocks and doctests, convert roles outside code."""
    out: list[str] = []
    in_fence = False
    i = 0
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        pad = line[: _indent(line)]
        if stripped.startswith("```"):
            in_fence = not in_fence
        if in_fence or stripped.startswith("```"):
            out.append(line)
            i += 1
        elif stripped.startswith(">>>"):
            # A doctest block runs until the next blank line.
            end = i
            while end < len(lines) and lines[end].strip():
                end += 1
            out.extend([f"{pad}```python", *lines[i:end], f"{pad}```"])
            i = end
        elif stripped.endswith("::"):
            # A literal block: the following lines indented deeper than the ``::`` line's text.
            text_indent = _content_indent(line)
            start = i + 1
            while start < len(lines) and not lines[start].strip():
                start += 1
            end = start
            while end < len(lines) and (
                not lines[end].strip() or _indent(lines[end]) > text_indent
            ):
                end += 1
            if end == start:
                out.append(_roles(line))
                i += 1
                continue
            prefix = line.rstrip()[:-2]
            if prefix.strip():
                out.extend([_roles(prefix.rstrip() + ("" if prefix[-1].isspace() else ":")), ""])
            pad = " " * text_indent
            code = [
                f"{pad}{code_line}" if code_line else "" for code_line in _dedent(lines[start:end])
            ]
            out.extend([f"{pad}```", *code, f"{pad}```"])
            if end < len(lines):
                out.append("")
            i = end
        else:
            out.append(_roles(line))
            i += 1
    return out


def _split_head(head: str, title: str) -> tuple[str, str]:
    """Split an entry line into its name and type, both without markup."""
    name, sep, type_ = head.partition(" : ")
    if not sep and title in _TYPE_ONLY_SECTIONS:
        name, type_ = "", head
    return _plain(name), _plain(type_)


def _render_entries(title: str, body: list[str]) -> list[str]:
    """Render an entry section such as Parameters or Returns."""
    entries: list[tuple[str, list[str]]] = []
    for line in _dedent(body):
        if line.strip() and not line[0].isspace():
            entries.append((line.strip(), []))
        elif entries:
            entries[-1][1].append(line)
    if title in ("Returns", "Yields") and len(entries) == 1:
        # A single value renders as "`type`: description" without a bullet.
        name, type_ = _split_head(entries[0][0], title)
        desc = _render_text(_dedent(entries[0][1]))
        label = f"`{type_ or name}`"
        return [f"{label}: {desc[0]}", *desc[1:]] if desc else [label]
    out: list[str] = []
    for head, desc_lines in entries:
        name, type_ = _split_head(head, title)
        label = f"`{name}` (`{type_}`)" if name and type_ else f"`{name or type_}`"
        desc = _render_text(_dedent(desc_lines))
        if not desc:
            out.append(f"- {label}")
            continue
        out.append(f"- {label}: {desc[0]}")
        out.extend(f"  {line}" if line.strip() else "" for line in desc[1:])
    return out


def render_numpy_docstring(text: str) -> str:
    """Convert a NumPy-style docstring to Markdown."""
    out: list[str] = []
    for title, body in _split_sections(text.split("\n")):
        if title is None:
            block = _render_text(_strip_blank(body))
        elif title in _ENTRY_SECTIONS:
            block = [f"**{_ENTRY_SECTIONS[title]}**:", "", *_render_entries(title, body)]
        else:
            block = [f"**{title}**:", "", *_render_text(_dedent(body))]
        if block:
            if out:
                out.append("")
            out.extend(block)
    return "\n".join(out)


def lost_words(text: str, rendered: str) -> dict[str, int]:
    """Return the words of a docstring that are missing from its rendered Markdown."""

    def words(s: str) -> collections.Counter:
        return collections.Counter(_WORD_RE.findall(s))

    # Roles render as their displayed name; Parameters sections are titled Arguments.
    expected = words(_ROLE_RE.sub(_role_name, text))
    actual = words(rendered)
    for word in ("Parameters", "Arguments"):
        expected.pop(word, None)
    return {word: count - actual[word] for word, count in expected.items() if count > actual[word]}


@dataclasses.dataclass
class NumpyProcessor(Processor):
    """Render NumPy-style docstrings; fail if any docstring word is lost in rendering."""

    def process(self, modules: list[docspec.Module], resolver: Resolver | None) -> None:
        lost: list[str] = []

        def visit(node: docspec.ApiObject) -> None:
            if not node.docstring:
                return
            text = node.docstring.content
            node.docstring.content = render_numpy_docstring(text)
            missing = lost_words(text, node.docstring.content)
            if missing:
                lost.append(f"{'.'.join(n.name for n in node.path)}: {missing}")

        docspec.visit(modules, visit)
        if lost:
            raise RuntimeError("Docstring content lost in rendering:\n" + "\n".join(lost))
