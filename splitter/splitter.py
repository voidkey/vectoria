import re
import uuid
from dataclasses import dataclass

# Separator priority: paragraph > line > Chinese sentence > English sentence > clause > word > char
_DEFAULT_SEPARATORS = ["\n\n", "\n", "。", ".", "？", "！", "?", "!", "；", ";", " ", ""]

_HEADING_LINE_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*#*\s*$")
_HEADING_SEARCH_RE = re.compile(r"^(#{1,6})\s+\S", re.MULTILINE)
_FENCE_RE = re.compile(r"^(`{3,}|~{3,})")
_TABLE_SEP_RE = re.compile(r"^\s*\|?\s*:?-{3,}:?\s*(\|\s*:?-{3,}:?\s*)+\|?\s*$")


@dataclass
class Chunk:
    id: str
    content: str
    index: int
    section_title: str = ""


def _has_markdown_structure(text: str) -> bool:
    """Cheap pre-check so plain prose/unstructured text skips block parsing."""
    if "#" in text and _HEADING_SEARCH_RE.search(text):
        return True
    if "```" in text or "~~~" in text:
        return True
    if "|" in text and "---" in text:
        return True
    return False


def _is_table_row(line: str) -> bool:
    s = line.strip()
    return bool(s) and "|" in s


def _split_into_sections(text: str) -> list[tuple[list[tuple[int, str]], str]]:
    """Partition Markdown into ``(heading_stack, body)`` sections.

    Respects fenced code blocks so ``# comments`` inside code never create
    phantom headings.
    """
    lines = text.splitlines(keepends=True)
    sections: list[tuple[list[tuple[int, str]], str]] = []
    heading_stack: list[tuple[int, str]] = []
    buf: list[str] = []
    in_fence: str | None = None

    for line in lines:
        stripped = line.lstrip()
        fence_m = _FENCE_RE.match(stripped)
        if fence_m:
            marker = fence_m.group(1)[0]
            if in_fence is None:
                in_fence = marker
            elif in_fence == marker:
                in_fence = None
            buf.append(line)
            continue

        if in_fence is None:
            hm = _HEADING_LINE_RE.match(stripped)
            if hm:
                if buf and "".join(buf).strip():
                    sections.append((list(heading_stack), "".join(buf)))
                    buf = []
                level = len(hm.group(1))
                title = hm.group(2).strip()
                while heading_stack and heading_stack[-1][0] >= level:
                    heading_stack.pop()
                heading_stack.append((level, title))
                continue

        buf.append(line)

    if buf and "".join(buf).strip():
        sections.append((list(heading_stack), "".join(buf)))
    elif heading_stack and not sections:
        # Heading-only document (no body lines after heading)
        sections.append((list(heading_stack), ""))

    return sections


def _split_section_into_blocks(body: str) -> list[tuple[str, str]]:
    """Split a section body into typed blocks: ``('code' | 'table' | 'prose', text)``."""
    lines = body.splitlines(keepends=True)
    blocks: list[tuple[str, str]] = []
    prose_buf: list[str] = []
    i = 0
    n = len(lines)

    def _flush_prose() -> None:
        if prose_buf:
            raw = "".join(prose_buf)
            if raw.strip():
                blocks.append(("prose", raw))
            prose_buf.clear()

    while i < n:
        line = lines[i]
        stripped = line.lstrip()

        # Fenced code block
        fence_m = _FENCE_RE.match(stripped)
        if fence_m:
            _flush_prose()
            marker = fence_m.group(1)[0]
            code_lines = [line]
            i += 1
            while i < n:
                code_lines.append(lines[i])
                close_m = _FENCE_RE.match(lines[i].lstrip())
                i += 1
                if close_m and close_m.group(1)[0] == marker:
                    break
            blocks.append(("code", "".join(code_lines)))
            continue

        # Markdown table (header row + separator row + 0..N data rows)
        if (
            i + 1 < n
            and _is_table_row(line)
            and _TABLE_SEP_RE.match(lines[i + 1])
        ):
            _flush_prose()
            tbl_lines = [line, lines[i + 1]]
            i += 2
            while i < n and _is_table_row(lines[i]) and not _HEADING_LINE_RE.match(lines[i].lstrip()):
                tbl_lines.append(lines[i])
                i += 1
            blocks.append(("table", "".join(tbl_lines)))
            continue

        prose_buf.append(line)
        i += 1

    _flush_prose()
    return blocks


def _split_table_preserving_header(table_text: str, max_size: int) -> list[str]:
    """Split an oversized Markdown table on row boundaries, repeating the header."""
    lines = table_text.splitlines(keepends=True)
    if len(lines) <= 2 or len(table_text) <= max_size:
        return [table_text.strip()] if table_text.strip() else []

    header = "".join(lines[:2])
    if len(header) >= max_size:
        # Degenerate ultra-wide header with tiny chunk_size — fall back to row chunks.
        return [table_text.strip()]

    out: list[str] = []
    cur = header
    for row in lines[2:]:
        if len(cur) + len(row) > max_size and cur != header:
            out.append(cur.strip())
            cur = header + row
        else:
            cur += row
    if cur.strip() and cur != header:
        out.append(cur.strip())
    elif not out and header.strip():
        out.append(header.strip())
    return out


class Splitter:
    """Markdown- and structure-aware recursive character text splitter.

    For Markdown documents containing headings, tables, or fenced code blocks
    (when ``markdown_aware=True``, the default):
      * Tracks heading hierarchy (``#`` / ``##`` / ``###``) and prepends a
        concise breadcrumb header (e.g. ``[Chapter 1 > Q3 Revenue]``) to each
        chunk so retrieval preserves section context across long documents.
      * Keeps Markdown tables and fenced code blocks intact whenever they fit
        within ``chunk_size``; oversized tables split on row boundaries while
        repeating the table header on every continuation chunk.

    Plain text with no Markdown structure goes straight through the fast
    recursive character separator pipeline (paragraph → line → sentence →
    word → char) with bounded ``chunk_overlap``.
    """

    def __init__(
        self,
        chunk_size: int = 512,
        chunk_overlap: int = 50,
        separators: list[str] | None = None,
        *,
        markdown_aware: bool = True,
        contextual_headers: bool = True,
    ):
        self.chunk_size = chunk_size
        self.chunk_overlap = chunk_overlap
        self.separators = separators or _DEFAULT_SEPARATORS
        self.markdown_aware = markdown_aware
        self.contextual_headers = contextual_headers

    def split(self, text: str) -> list[Chunk]:
        if not text or not text.strip():
            return []
        if not self.markdown_aware or not _has_markdown_structure(text):
            splits = self._recursive_split(text, self.separators, self.chunk_size)
            return self._merge_splits(splits)
        return self._split_markdown(text)

    def _format_prefix(self, heading_stack: list[tuple[int, str]]) -> tuple[str, str]:
        """Return ``(prefix_str, section_title)`` for a section's heading stack."""
        if not heading_stack:
            return "", ""
        section_title = heading_stack[-1][1]
        if not self.contextual_headers:
            return "", section_title
        breadcrumb = " > ".join(t for _, t in heading_stack)
        max_prefix_chars = max(24, int(self.chunk_size * 0.3))
        if len(breadcrumb) + 3 > max_prefix_chars:
            # Prefer the innermost heading(s) if the full path is very long.
            breadcrumb = section_title[: max_prefix_chars - 3]
        return f"[{breadcrumb}]\n", section_title

    def _split_markdown(self, text: str) -> list[Chunk]:
        sections = _split_into_sections(text)
        chunks: list[Chunk] = []
        idx = 0

        for heading_stack, body in sections:
            prefix, section_title = self._format_prefix(heading_stack)
            effective_size = max(64, self.chunk_size - len(prefix))

            if not body.strip():
                if prefix.strip():
                    chunks.append(Chunk(
                        id=str(uuid.uuid4()),
                        content=prefix.strip(),
                        index=idx,
                        section_title=section_title,
                    ))
                    idx += 1
                continue

            blocks = _split_section_into_blocks(body)
            # Collect atomic text units for this section, merging adjacent small
            # blocks up to effective_size while keeping tables/code intact.
            section_units: list[str] = []
            for kind, blk in blocks:
                blk_clean = blk.strip()
                if not blk_clean:
                    continue
                if kind == "table":
                    if len(blk_clean) <= effective_size:
                        section_units.append(blk_clean)
                    else:
                        section_units.extend(
                            _split_table_preserving_header(blk, effective_size)
                        )
                elif kind == "code":
                    if len(blk_clean) <= effective_size:
                        section_units.append(blk_clean)
                    else:
                        # Oversized code block: split by lines without losing content.
                        code_pieces = self._recursive_split(
                            blk_clean, ["\n", " ", ""], effective_size,
                        )
                        merged_code = self._merge_splits(code_pieces, limit=effective_size)
                        section_units.extend(c.content for c in merged_code)
                else:
                    prose_pieces = self._recursive_split(
                        blk_clean, self.separators, effective_size,
                    )
                    merged_prose = self._merge_splits(prose_pieces, limit=effective_size)
                    section_units.extend(c.content for c in merged_prose)

            # Pack small sibling blocks within the same section (e.g. a short intro
            # sentence + a small table) into one chunk when they fit cleanly.
            packed: list[str] = []
            cur = ""
            for unit in section_units:
                if not cur:
                    cur = unit
                elif len(cur) + 2 + len(unit) <= effective_size:
                    cur = f"{cur}\n\n{unit}"
                else:
                    packed.append(cur)
                    cur = unit
            if cur:
                packed.append(cur)

            for piece in packed:
                full = f"{prefix}{piece}" if prefix else piece
                chunks.append(Chunk(
                    id=str(uuid.uuid4()),
                    content=full,
                    index=idx,
                    section_title=section_title,
                ))
                idx += 1

        return chunks

    def _recursive_split(
        self, text: str, separators: list[str], chunk_size: int,
    ) -> list[str]:
        """Recursively split text using separators in priority order."""
        if len(text) <= chunk_size:
            return [text] if text.strip() else []

        # Find the best separator that actually splits this text
        sep = ""
        remaining_seps = separators
        for i, candidate in enumerate(separators):
            if candidate == "":
                sep = candidate
                remaining_seps = []
                break
            if candidate in text:
                sep = candidate
                remaining_seps = separators[i + 1 :]
                break

        # Split by the chosen separator. When no separator works, slice by
        # chunk_size rather than materializing one str per character — a
        # multi-MB text with no separators otherwise allocates tens of millions
        # of single-char str objects (~50 bytes each) and blows up memory.
        if sep == "":
            pieces = [text[i : i + chunk_size] for i in range(0, len(text), chunk_size)]
        else:
            pieces = _split_keeping_separator(text, sep)

        # Recursively split pieces that are still too large
        result: list[str] = []
        for piece in pieces:
            if not piece.strip():
                continue
            if len(piece) <= chunk_size:
                result.append(piece)
            elif remaining_seps:
                result.extend(self._recursive_split(piece, remaining_seps, chunk_size))
            else:
                result.append(piece)
        return result

    def _merge_splits(self, splits: list[str], *, limit: int | None = None) -> list[Chunk]:
        """Merge small splits into chunks respecting chunk_size and overlap."""
        max_len = limit if limit is not None else self.chunk_size
        chunks: list[Chunk] = []
        current: list[str] = []
        current_len = 0
        idx = 0

        for piece in splits:
            piece_len = len(piece)

            if current_len + piece_len > max_len and current:
                content = "".join(current).strip()
                if content:
                    chunks.append(Chunk(
                        id=str(uuid.uuid4()), content=content, index=idx,
                    ))
                    idx += 1

                # Keep overlap from the tail of current chunk
                overlap: list[str] = []
                overlap_len = 0
                for s in reversed(current):
                    if overlap_len + len(s) > self.chunk_overlap:
                        break
                    overlap.append(s)
                    overlap_len += len(s)
                overlap.reverse()
                current = overlap
                current_len = overlap_len

            current.append(piece)
            current_len += piece_len

        content = "".join(current).strip()
        if content:
            chunks.append(Chunk(
                id=str(uuid.uuid4()), content=content, index=idx,
            ))

        return chunks


def _split_keeping_separator(text: str, sep: str) -> list[str]:
    """Split text by separator, keeping the separator attached to the preceding piece."""
    escaped = re.escape(sep)
    parts = re.split(f"({escaped})", text)
    # Re-attach separators: [content, sep, content, sep, ...] → [content+sep, content+sep, ...]
    result: list[str] = []
    i = 0
    while i < len(parts):
        piece = parts[i]
        if i + 1 < len(parts) and parts[i + 1] == sep:
            piece += parts[i + 1]
            i += 2
        else:
            i += 1
        if piece:
            result.append(piece)
    return result
