"""pydoc-markdown processor that renders NumPy-style docstrings as Markdown."""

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

_HEADER_RE = re.compile(r"^[A-Z][A-Za-z ]*$")
_UNDERLINE_RE = re.compile(r"^-{3,}$")
_ROLE_RE = re.compile(r":(?:py:)?[a-z]+:`(?P<target>[^`]+)`")


def _convert_role(match: re.Match) -> str:
    """Render a Sphinx role such as :meth:`~a.B.c` as inline code."""
    target = match.group("target")
    titled = re.fullmatch(r"(?P<title>.+?)\s*<(?P<ref>[^>]+)>", target)
    if titled:
        return f"`{titled.group('title')}`"
    target = target.lstrip("!")
    if target.startswith("~"):
        target = target[1:].rsplit(".", 1)[-1]
    return f"`{target}`"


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


def _fence_literal_blocks(lines: list[str]) -> list[str]:
    """Turn ReST literal blocks (a line ending in ``::`` plus an indented block) into fences."""
    out: list[str] = []
    i = 0
    while i < len(lines):
        line = lines[i]
        i += 1
        if not line.rstrip().endswith("::"):
            out.append(line)
            continue
        start = i
        while start < len(lines) and not lines[start].strip():
            start += 1
        end = start
        while end < len(lines) and (not lines[end].strip() or lines[end][0].isspace()):
            end += 1
        if end == start:
            out.append(line)
            continue
        prefix = line.rstrip()[:-2].rstrip()
        if prefix:
            out.extend([f"{prefix}:", ""])
        out.extend(["```", *_dedent(lines[start:end]), "```"])
        if end < len(lines):
            out.append("")
        i = end
    return out


def _render_entry(head: str, desc: list[str], title: str) -> str:
    """Render one ``name : type`` entry as a list item, nesting its description."""
    name, sep, type_ = head.partition(" : ")
    if not sep and title in ("Returns", "Yields", "Raises", "Warns"):
        name, type_ = "", head
    type_ = type_.strip()
    if type_.endswith(", optional"):
        type_ = type_[: -len(", optional")]
    if name and type_:
        label = f"`{name.strip()}` (`{type_}`)"
    else:
        label = f"`{(name or type_).strip()}`"
    desc = _dedent(desc)
    if not desc:
        return f"- {label}"
    rest = [f"  {line}" if line.strip() else "" for line in desc[1:]]
    return "\n".join([f"- {label}: {desc[0]}", *rest])


def _render_entries(title: str, body: list[str]) -> list[str]:
    """Render an entry section such as Parameters or Returns."""
    entries: list[tuple[str, list[str]]] = []
    for line in _dedent(body):
        if line.strip() and not line[0].isspace():
            entries.append((line.strip(), []))
        elif entries:
            entries[-1][1].append(line)
    if title == "Returns" and len(entries) == 1:
        # A single return value renders as "`type`: description" without a bullet.
        head, desc = entries[0]
        label = f"`{(head.partition(' : ')[2] or head).strip()}`"
        desc = _dedent(desc)
        return [f"{label}: {desc[0]}", *desc[1:]] if desc else [label]
    return [_render_entry(head, desc, title) for head, desc in entries]


def _render_examples(body: list[str]) -> list[str]:
    """Render an Examples section, fencing doctest blocks as Python code."""
    lines = _fence_literal_blocks(_dedent(body))
    if any(line.lstrip().startswith("```") for line in lines):
        return lines
    out: list[str] = []
    in_code = False
    for line in lines:
        starts_prompt = line.startswith((">>>", "..."))
        if starts_prompt and not in_code:
            out.append("```python")
            in_code = True
        elif in_code and not line.strip():
            out.append("```")
            in_code = False
        out.append(line)
    if in_code:
        out.append("```")
    return out


def render_numpy_docstring(text: str) -> str:
    """Convert a NumPy-style docstring to Markdown."""
    text = _ROLE_RE.sub(_convert_role, text)
    out: list[str] = []
    for title, body in _split_sections(text.split("\n")):
        if title is None:
            block = _fence_literal_blocks(_strip_blank(body))
        elif title in _ENTRY_SECTIONS:
            block = [f"**{_ENTRY_SECTIONS[title]}**:", "", *_render_entries(title, body)]
        elif title == "Examples":
            block = [f"**{title}**:", "", *_render_examples(body)]
        else:
            block = [f"**{title}**:", "", *_fence_literal_blocks(_dedent(body))]
        if block:
            if out:
                out.append("")
            out.extend(block)
    return "\n".join(out)


@dataclasses.dataclass
class NumpyProcessor(Processor):
    """Render NumPy-style docstrings, keeping every section and Sphinx roles as inline code."""

    def process(self, modules: list[docspec.Module], resolver: Resolver | None) -> None:
        docspec.visit(modules, self._process)

    def _process(self, node: docspec.ApiObject) -> None:
        if node.docstring:
            node.docstring.content = render_numpy_docstring(node.docstring.content)
