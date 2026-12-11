"""Deterministic post-parse cleaning, canonical image anchoring, structured
sections IR, document profiling, and budget-aware context packing.

All functions in this module are pure, fast, and require zero LLM calls.
They bridge the gap between raw parser output ("parser dump") and
downstream content-generation / agent workflows that need clean prose,
accurate numbers/tables, text-image positional binding, and bounded context.
"""
from __future__ import annotations

from collections import Counter
import html as html_lib
import math
import re
from typing import Any

from api.image_utils import is_decorative_image
from parsers.image_ref import ImageRef
from parsers.outline import extract_outline

# ---------------------------------------------------------------------------
# Regexes
# ---------------------------------------------------------------------------

_IMG_REF_RE = re.compile(r"!\[([^\]]*)\]\(([^)]+)\)")
_CANONICAL_IMG_RE = re.compile(r"!\[([^\]]*)\]\(image://(\d+)\)")
_HEADING_LINE_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*$")
_SLIDE_HEADING_RE = re.compile(r"^Slide\s+(\d+)(?:\s*[:：\-]\s*(.*))?$", re.IGNORECASE)
_NOTES_HEADING_RE = re.compile(r"^Notes?$", re.IGNORECASE)

# Layout-only HTML tags frequently emitted by PaddleOCR-VL / PDF / HTML parsers.
_BR_TAG_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_HTML_TABLE_RE = re.compile(r"<table\b[^>]*>[\s\S]*?</table>", re.IGNORECASE)
_LAYOUT_TAG_RE = re.compile(
    r"</?(?:div|span|p|section|article|header|footer|center|font|sup|sub|u|b|strong|em|i)\b[^>]*>",
    re.IGNORECASE,
)

# Pagination / running-number noise lines.
_PAGE_NUMBER_LINE_RE = re.compile(
    r"^\s*(?:"
    r"(?:page|p\.?)\s*\d+\s*(?:(?:/|of)\s*\d+)?"
    r"|第\s*\d+\s*页(?:\s*/\s*共\s*\d+\s*页)?"
    r"|[-—–]\s*\d+\s*[-—–]"
    r")\s*$",
    re.IGNORECASE,
)

# Invisible control characters that confuse downstream normalizers / TTS.
_INVISIBLE_CHARS_RE = re.compile(r"[\u200b\u200c\u200d\ufeff\x0b\x0c]")
_HYPHEN_WRAP_RE = re.compile(r"([A-Za-z]{2,})-\n([a-z]{2,})")
_MULTI_BLANK_RE = re.compile(r"\n{3,}")

# Common trailing boilerplate CTAs on web articles (WeChat / blogs).
# Matched ONLY in the trailing tail of a document so genuine in-body
# discussion of these phrases is never removed.
_BOILERPLATE_TAIL_RE = re.compile(
    r"(?:"
    r"点击上方蓝字关注|点击蓝字关注|长按(?:下方)?识别二维码|扫描(?:下方)?二维码|"
    r"点个?[「“\"']?(?:在看|赞)[」”\"']?|转发分享|点赞\s*[、/·]\s*在看|"
    r"阅读原文|往期(?:精选|回顾|推荐)|商务合作|转载(?:请联系|须知)|"
    r"免责声明\s*[:：]|版权归原作者所有|关注公众号|"
    r"subscribe\s+to\s+our\s+newsletter|follow\s+us\s+on"
    r")",
    re.IGNORECASE,
)

# Plain-text stripping helpers (for plain-text / TTS-ready view).
_FRONT_MATTER_RE = re.compile(r"^\s*---\s*\n[\s\S]*?\n---\s*\n")
_MD_LINK_RE = re.compile(r"\[([^\]]+)\]\([^)]+\)")
_INLINE_CODE_RE = re.compile(r"`([^`]+)`")
_BOLD_ITALIC_RE = re.compile(r"(\*\*|__|\*|_)([^\n*_]+?)\1")
_TABLE_SEP_LINE_RE = re.compile(r"^\s*\|?\s*:?-{3,}:?\s*(?:\|\s*:?-{3,}:?\s*)+\|?\s*$")
_BLOCKQUOTE_RE = re.compile(r"^\s*>+\s?")
_BULLET_RE = re.compile(r"^\s*(?:[-*+•·]\s+(?:\[[ xX]\]\s+)?)")

# Document profile detectors.
_TIMESTAMP_LINE_RE = re.compile(r"^\s*\[?\d{1,2}:\d{2}(?::\d{2})?\]?\s+")
_NUMERIC_FACT_RE = re.compile(
    r"(?:"
    r"\d+(?:\.\d+)?\s*(?:%|‰|倍|x|X|亿|万|千|元|美元|亿元|万元|ms|s|GB|MB|TB|K|M|B|T)\b"
    r"|(?:¥|\$|€|£)\s*\d+(?:[.,]\d+)?"
    r"|(?:19|20)\d{2}\s*年"
    r")",
)
_BARE_LINK_LINE_RE = re.compile(
    r"^\s*(?:[-*+]\s+)?(?:https?://\S+|\[[^\]]+\]\(https?://[^)]+\))\s*$",
    re.IGNORECASE,
)
_CJK_HAN_RE = re.compile(r"[\u4e00-\u9fff]")
_JP_KANA_RE = re.compile(r"[\u3040-\u309f\u30a0-\u30ff]")
_KO_HANGUL_RE = re.compile(r"[\uac00-\ud7af]")
_LATIN_WORD_RE = re.compile(r"[A-Za-z][A-Za-z0-9'-]*")


# ---------------------------------------------------------------------------
# HTML table -> Markdown table
# ---------------------------------------------------------------------------

def _html_table_to_markdown(match: re.Match) -> str:
    """Best-effort conversion of a simple HTML <table> into Markdown table."""
    raw_table = match.group(0)
    # Bail out on nested tables — safer to strip tags cleanly than corrupt structure.
    if raw_table.lower().count("<table") > 1:
        return raw_table
    try:
        import lxml.html

        root = lxml.html.fromstring(raw_table)
        rows: list[list[str]] = []
        for tr in root.findall(".//tr"):
            cells = tr.findall("./th") + tr.findall("./td")
            if not cells:
                continue
            row = [
                re.sub(r"\s+", " ", (c.text_content() or "")).strip().replace("|", "\\|")
                for c in cells
            ]
            if any(row):
                rows.append(row)
        if not rows:
            return ""
        col_count = max(len(r) for r in rows)
        norm = [r + [""] * (col_count - len(r)) for r in rows]
        lines = [
            "| " + " | ".join(norm[0]) + " |",
            "| " + " | ".join(["---"] * col_count) + " |",
        ]
        for r in norm[1:]:
            lines.append("| " + " | ".join(r) + " |")
        return "\n\n" + "\n".join(lines) + "\n\n"
    except Exception:
        return raw_table


def _split_code_fences(text: str) -> list[tuple[bool, str]]:
    """O(N) line-based fenced-code splitter immune to unclosed-fence backtracking.

    Returns ``[(is_code, segment), ...]`` preserving original newlines.
    """
    if "```" not in text and "~~~" not in text:
        return [(False, text)]
    segments: list[tuple[bool, str]] = []
    buf: list[str] = []
    in_code = False
    fence_char = ""
    for line in text.splitlines(keepends=True):
        stripped = line.lstrip()
        if not in_code:
            if stripped.startswith("```") or stripped.startswith("~~~"):
                if buf:
                    segments.append((False, "".join(buf)))
                    buf = []
                in_code = True
                fence_char = stripped[:3]
                buf.append(line)
            else:
                buf.append(line)
        else:
            buf.append(line)
            if stripped.startswith(fence_char):
                segments.append((True, "".join(buf)))
                buf = []
                in_code = False
                fence_char = ""
    if buf:
        segments.append((in_code, "".join(buf)))
    return segments


def _strip_code_fences(text: str) -> str:
    return "".join(seg for is_code, seg in _split_code_fences(text) if not is_code)


def _clean_non_code_segment(text: str) -> str:
    if "<" in text:
        lower = text.lower()
        if "<table" in lower and "</table>" in lower:
            text = _HTML_TABLE_RE.sub(_html_table_to_markdown, text)
        text = _BR_TAG_RE.sub("\n", text)
        text = _LAYOUT_TAG_RE.sub("", text)
    # Unescape common HTML entities left by HTML/PDF layout parsers (&nbsp;, &amp;, ...)
    if "&" in text:
        text = html_lib.unescape(text)
    if "\u00a0" in text:
        text = text.replace("\u00a0", " ")
    if "-\n" in text:
        text = _HYPHEN_WRAP_RE.sub(r"\1\2", text)
    return text


def _strip_repeated_headers_footers(lines: list[str]) -> list[str]:
    """Remove short standalone lines repeated identically across >=4 pages.

    Conservative thresholds (len<=60, count>=4, excluding headings/lists/tables/
    colon-terminated labels) avoid false positives on repeated short prose cues.
    """
    candidates: Counter[str] = Counter()
    for line in lines:
        s = line.strip()
        if (
            s
            and len(s) <= 60
            and not s.startswith(("#", "|", "![", "-", "*", "+", ">"))
            and not s.endswith((":", "：", "。", ".", "！", "!", "？", "?"))
        ):
            candidates[s] += 1
    repeated = {s for s, cnt in candidates.items() if cnt >= 4}
    if not repeated:
        return lines
    return [line for line in lines if line.strip() not in repeated]


def _trim_web_boilerplate_tail(lines: list[str]) -> list[str]:
    """Strip trailing social-CTA / follow-us lines from the tail of web articles."""
    if len(lines) < 4:
        return lines
    # Only inspect the last 25% (at least 6, at most 15 non-empty lines).
    non_empty_indices = [i for i, l in enumerate(lines) if l.strip()]
    if len(non_empty_indices) < 4:
        return lines
    tail_window = max(6, min(15, len(non_empty_indices) // 4))
    cutoff_idx = non_empty_indices[-tail_window]

    out = list(lines)
    # Walk backwards from the end, removing boilerplate lines and blank lines
    # once we see consecutive tail noise.
    i = len(out) - 1
    while i >= cutoff_idx:
        s = out[i].strip()
        if not s:
            i -= 1
            continue
        if len(s) <= 120 and _BOILERPLATE_TAIL_RE.search(s):
            out[i] = ""
            i -= 1
            continue
        break
    return out


def clean_markdown(
    markdown: str,
    *,
    source_type: str = "",
    plain_text: bool = False,
) -> str:
    """Deterministically clean parsed Markdown for downstream LLM consumption.

    * Strips invisible control characters and layout-only HTML tags (while
      converting simple HTML tables into Markdown tables and preserving
      fenced code blocks verbatim).
    * Removes standalone page-number lines and repeated running headers/footers.
    * Trims trailing web boilerplate CTAs when ``source_type == "url"``.
    * When ``plain_text=True``, additionally strips Markdown syntax to yield
      clean spoken-ready prose (suitable for plain-text / TTS consumers).
    """
    if not markdown:
        return ""

    text = _INVISIBLE_CHARS_RE.sub("", markdown.replace("\r\n", "\n").replace("\r", "\n"))
    text = _FRONT_MATTER_RE.sub("", text)

    # Preserve fenced code blocks untouched during HTML/entity cleanup.
    text = "".join(
        seg if is_code else _clean_non_code_segment(seg)
        for is_code, seg in _split_code_fences(text)
    )

    lines = [line.rstrip() for line in text.split("\n")]
    # Drop standalone page number lines (skip inside code fences).
    in_code = False
    filtered: list[str] = []
    for line in lines:
        if line.lstrip().startswith(("```", "~~~")):
            in_code = not in_code
            filtered.append(line)
            continue
        if not in_code and _PAGE_NUMBER_LINE_RE.match(line):
            continue
        filtered.append(line)

    if len(filtered) >= 60:
        filtered = _strip_repeated_headers_footers(filtered)

    if source_type == "url":
        filtered = _trim_web_boilerplate_tail(filtered)

    result = _MULTI_BLANK_RE.sub("\n\n", "\n".join(filtered)).strip()

    if not plain_text:
        return result

    return markdown_to_plain_text(result)


def markdown_to_plain_text(markdown: str) -> str:
    """Convert Markdown to clean prose without markup, image refs, or table dividers."""
    if not markdown:
        return ""
    text = _strip_code_fences(markdown)
    text = _IMG_REF_RE.sub("", text)
    text = _MD_LINK_RE.sub(r"\1", text)
    text = _INLINE_CODE_RE.sub(r"\1", text)
    text = _BOLD_ITALIC_RE.sub(r"\2", text)

    out_lines: list[str] = []
    for line in text.split("\n"):
        if _TABLE_SEP_LINE_RE.match(line):
            continue
        line = _BLOCKQUOTE_RE.sub("", line)
        m = _HEADING_LINE_RE.match(line)
        if m:
            line = m.group(2)
        line = _BULLET_RE.sub("", line)
        line = re.sub(r"[ \t]+", " ", line).strip()
        out_lines.append(line)
    return _MULTI_BLANK_RE.sub("\n\n", "\n".join(out_lines)).strip()


# ---------------------------------------------------------------------------
# Canonical inline image anchors
# ---------------------------------------------------------------------------

def rewrite_image_anchors(
    markdown: str,
    refs: list[ImageRef],
    *,
    dropped_names: set[str] | None = None,
) -> str:
    """Rewrite matched raw markdown image references to canonical ``image://{idx}``.

    ``refs`` must be the surviving refs in final ``image_index`` order
    (0, 1, 2, ...) as returned by ``extract_metadata_into_refs``. References
    matching ``dropped_names`` (images filtered out by size gates) are removed
    so dead local image links don't linger in cleaned markdown; unrelated
    external links remain intact.
    """
    if not markdown or (not refs and not dropped_names):
        return markdown

    name_to_idx: list[tuple[str, int]] = [(r.name, idx) for idx, r in enumerate(refs)]
    used_indices: set[int] = set()
    dropped = dropped_names or set()

    def _replace(match: re.Match) -> str:
        alt = match.group(1)
        ref_path = match.group(2)
        if not ref_path or ref_path.startswith("image://"):
            return match.group(0)
        for name, idx in name_to_idx:
            if idx in used_indices:
                continue
            if name == ref_path or name in ref_path or ref_path in name:
                used_indices.add(idx)
                return f"![{alt}](image://{idx})"
        ref_base = ref_path.rsplit("/", 1)[-1]
        for dname in dropped:
            if ref_path == dname or (ref_base and ref_base == dname):
                return ""
        return match.group(0)

    rewritten = _IMG_REF_RE.sub(_replace, markdown)
    return _MULTI_BLANK_RE.sub("\n\n", rewritten).strip()


# ---------------------------------------------------------------------------
# Structured sections IR
# ---------------------------------------------------------------------------

def _count_tables(text: str) -> int:
    """Count markdown tables by separator rows (outside fenced code blocks)."""
    stripped = _strip_code_fences(text)
    return sum(1 for line in stripped.split("\n") if _TABLE_SEP_LINE_RE.match(line))


def _chunk_headingless_text(text: str, target_chars: int = 1800) -> list[str]:
    """Split long headingless prose into paragraph-bounded chunks."""
    if len(text) <= target_chars:
        return [text]
    paragraphs = [p.strip() for p in re.split(r"\n{2,}", text) if p.strip()]
    chunks: list[str] = []
    cur: list[str] = []
    cur_len = 0
    for p in paragraphs:
        if cur and cur_len + len(p) + 2 > target_chars:
            chunks.append("\n\n".join(cur))
            cur = [p]
            cur_len = len(p)
        else:
            cur.append(p)
            cur_len += len(p) + (2 if cur else 0)
    if cur:
        chunks.append("\n\n".join(cur))
    return chunks


def extract_sections(
    markdown: str,
    images: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Split a Markdown document into ordered structural sections with image binding.

    * Preserves heading hierarchy (``level``, ``title``).
    * For PPTX decks (``## Slide N`` + nested ``### Notes``), folds speaker
      notes into ``speaker_notes`` on the parent slide section.
    * Attaches ``image_indexes`` via canonical ``image://{idx}`` anchors first,
      then falls back to ``section_title`` / ``context`` matching from ``images``.
    * Falls back to paragraph-grouped sections when a document has no headings.
    """
    if not markdown or not markdown.strip():
        return []

    raw_sections: list[dict[str, Any]] = []
    cur_level = 0
    cur_title = ""
    cur_lines: list[str] = []
    in_code = False

    def _flush() -> None:
        body = "\n".join(cur_lines).strip()
        if not cur_title and not body:
            return
        raw_sections.append({
            "level": cur_level,
            "title": cur_title,
            "text": body,
            "speaker_notes": "",
            "slide_number": None,
        })

    for line in markdown.split("\n"):
        if line.lstrip().startswith(("```", "~~~")):
            in_code = not in_code
            cur_lines.append(line)
            continue
        if not in_code:
            m = _HEADING_LINE_RE.match(line)
            if m:
                _flush()
                cur_level = len(m.group(1))
                cur_title = m.group(2).strip()
                cur_lines = []
                continue
        cur_lines.append(line)
    _flush()

    # Fold PPTX `### Notes` directly onto the preceding `## Slide N` section.
    merged: list[dict[str, Any]] = []
    for sec in raw_sections:
        slide_m = _SLIDE_HEADING_RE.match(sec["title"])
        if slide_m:
            sec["slide_number"] = int(slide_m.group(1))
        if (
            merged
            and _NOTES_HEADING_RE.match(sec["title"])
            and merged[-1].get("slide_number") is not None
        ):
            existing = merged[-1]["speaker_notes"]
            merged[-1]["speaker_notes"] = (
                f"{existing}\n\n{sec['text']}".strip() if existing else sec["text"]
            )
            continue
        merged.append(sec)

    # Headingless document: split long flat prose into manageable paragraph sections.
    if len(merged) == 1 and merged[0]["level"] == 0 and len(merged[0]["text"]) > 2000:
        parts = _chunk_headingless_text(merged[0]["text"])
        merged = [
            {
                "level": 0,
                "title": f"Part {i + 1}" if len(parts) > 1 else "",
                "text": p,
                "speaker_notes": "",
                "slide_number": None,
            }
            for i, p in enumerate(parts)
        ]

    # Bind images to sections.
    valid_img_indices: set[int] = set()
    images_by_idx: dict[int, dict[str, Any]] = {}
    if images:
        for im in images:
            idx = im.get("index")
            if isinstance(idx, int):
                valid_img_indices.add(idx)
                images_by_idx[idx] = im

    assigned_images: set[int] = set()
    sections_out: list[dict[str, Any]] = []
    for s_idx, sec in enumerate(merged):
        text = sec["text"]
        notes = sec["speaker_notes"]
        combined = f"{text}\n{notes}" if notes else text
        anchored = [
            int(m.group(2))
            for m in _CANONICAL_IMG_RE.finditer(combined)
            if images is None or int(m.group(2)) in valid_img_indices
        ]
        # Preserve order, dedupe.
        img_idxs: list[int] = []
        for idx in anchored:
            if idx not in img_idxs:
                img_idxs.append(idx)
                assigned_images.add(idx)

        sections_out.append({
            "index": s_idx,
            "level": sec["level"],
            "title": sec["title"],
            "text": text,
            "speaker_notes": notes,
            "slide_number": sec["slide_number"],
            "char_count": len(text) + len(notes),
            "table_count": _count_tables(text),
            "numeric_fact_count": len(_NUMERIC_FACT_RE.findall(combined)),
            "image_indexes": img_idxs,
        })

    # Second pass: assign remaining images (e.g. URL-fetched images without
    # inline canonical anchors) by exact section_title or context overlap.
    if images and sections_out:
        title_to_sec: dict[str, int] = {}
        for sec in sections_out:
            t = sec["title"].strip().lower()
            if t and t not in title_to_sec:
                title_to_sec[t] = sec["index"]

        for im in images:
            idx = im.get("index")
            if not isinstance(idx, int) or idx in assigned_images:
                continue
            target_sec: int | None = None
            st = (im.get("section_title") or "").strip().lower()
            if st and st in title_to_sec:
                target_sec = title_to_sec[st]
            if target_sec is None:
                page = im.get("page")
                if isinstance(page, int):
                    for sec in sections_out:
                        if sec.get("slide_number") == page:
                            target_sec = sec["index"]
                            break
            if target_sec is None:
                ctx = (im.get("context") or "").strip()
                probe = ctx[:60] if len(ctx) >= 20 else ctx
                if probe:
                    for sec in sections_out:
                        if probe in sec["text"]:
                            target_sec = sec["index"]
                            break
            if target_sec is not None:
                sections_out[target_sec]["image_indexes"].append(idx)
                assigned_images.add(idx)

    return sections_out


# ---------------------------------------------------------------------------
# Deterministic Document Profile ("素材体检")
# ---------------------------------------------------------------------------

def detect_language(text: str) -> str:
    """Fast Unicode-script language detector returning zh / ja / ko / en / mixed / unknown."""
    if not text:
        return "unknown"
    sample = text[:12000]
    kana = len(_JP_KANA_RE.findall(sample))
    hangul = len(_KO_HANGUL_RE.findall(sample))
    han = len(_CJK_HAN_RE.findall(sample))
    latin_chars = sum(len(m.group(0)) for m in _LATIN_WORD_RE.finditer(sample))

    total = kana + hangul + han + latin_chars
    if total < 10:
        return "unknown"
    if kana >= 8 and (kana + han) / total >= 0.25:
        return "ja"
    if hangul >= 8 and hangul / total >= 0.25:
        return "ko"
    if han / total >= 0.35:
        return "zh"
    if latin_chars / total >= 0.65:
        return "en"
    return "mixed"


def estimate_spoken_seconds(plain: str, language: str) -> int:
    """Rough narration duration estimate (seconds) for downstream pacing."""
    if not plain:
        return 0
    if language == "en":
        words = len(_LATIN_WORD_RE.findall(plain))
        return max(1, math.ceil(words / 2.6))
    if language == "ja":
        chars = len(re.sub(r"\s+", "", plain))
        return max(1, math.ceil(chars / 4.5))
    # Default CJK / mixed (~4.2 chars/sec)
    chars = len(re.sub(r"\s+", "", plain))
    return max(1, math.ceil(chars / 4.2))


def summarize_images(images: list[dict[str, Any]] | None) -> dict[str, int]:
    """Compute counts of total, usable, decorative, and vision statuses."""
    summary = {
        "total": 0,
        "usable": 0,
        "decorative": 0,
        "vision_completed": 0,
        "vision_pending": 0,
        "vision_failed": 0,
        "vision_skipped": 0,
    }
    if not images:
        return summary
    for im in images:
        summary["total"] += 1
        cat = im.get("category") or ""
        decorative = im.get("is_decorative")
        if decorative is None:
            decorative = is_decorative_image(
                category=cat, width=im.get("width"), height=im.get("height"),
            )
        if decorative:
            summary["decorative"] += 1
        else:
            summary["usable"] += 1
        vs = (im.get("vision_status") or "pending").lower()
        key = f"vision_{vs}"
        if key in summary:
            summary[key] += 1
    return summary


def compute_vision_status(
    image_summary: dict[str, int],
    *,
    image_status: str = "",
) -> str:
    """Aggregate document-level vision status from per-image counts.

    When ``image_status == "pending"`` and no image rows exist yet (e.g. async
    URL image download is still running), report ``"pending"`` rather than
    ``"none"`` so polling clients do not exit early and miss images.
    """
    total = image_summary["total"]
    if total == 0:
        return "pending" if (image_status or "").lower() == "pending" else "none"
    if image_summary["vision_pending"] > 0:
        return "pending"
    if image_summary["vision_completed"] > 0 and image_summary["vision_failed"] > 0:
        return "partial"
    if image_summary["vision_completed"] > 0:
        return "completed"
    if image_summary["vision_failed"] > 0:
        return "failed"
    return "skipped"


def compute_document_profile(
    markdown: str,
    *,
    source: str = "",
    source_type: str = "",
    page_count: int | None = None,
    images: list[dict[str, Any]] | None = None,
    image_status: str = "",
) -> dict[str, Any]:
    """Build a deterministic, zero-LLM-cost profile of a document."""
    cleaned = clean_markdown(markdown, source_type=source_type)
    plain = markdown_to_plain_text(cleaned)
    lang = detect_language(plain)
    sections = extract_sections(cleaned, images)
    img_summary = summarize_images(images)
    table_count = _count_tables(cleaned)
    numeric_facts = len(_NUMERIC_FACT_RE.findall(plain))
    has_speaker_notes = any(bool(s.get("speaker_notes")) for s in sections)

    # Determine content shape.
    src_lower = (source or "").lower()
    non_empty_lines = [l.strip() for l in cleaned.split("\n") if l.strip()]
    n_lines = max(1, len(non_empty_lines))

    slide_count = sum(1 for s in sections if s.get("slide_number") is not None)
    timestamp_lines = sum(1 for l in non_empty_lines if _TIMESTAMP_LINE_RE.match(l))
    link_lines = sum(1 for l in non_empty_lines if _BARE_LINK_LINE_RE.match(l))
    table_lines = sum(1 for l in non_empty_lines if l.startswith("|") and l.endswith("|"))
    bullet_or_heading = sum(
        1 for l in non_empty_lines
        if l.startswith(("#", "-", "*", "+", "•", "·"))
    )
    code_chars = sum(
        len(seg) for is_code, seg in _split_code_fences(cleaned) if is_code
    )
    avg_line_len = sum(len(l) for l in non_empty_lines) / n_lines

    usable_imgs = img_summary["usable"]
    clean_chars = len(plain)

    if src_lower.endswith((".pptx", ".ppt")) or (slide_count >= 2 and slide_count >= len(sections) * 0.5):
        shape = "slide_deck"
    elif timestamp_lines >= 3 and timestamp_lines / n_lines >= 0.4:
        shape = "transcript"
    elif (usable_imgs >= 3 and clean_chars / usable_imgs < 180) or (usable_imgs >= 2 and clean_chars < 400):
        shape = "image_heavy"
    elif cleaned and code_chars / len(cleaned) >= 0.45:
        shape = "code_or_config"
    elif src_lower.endswith((".xlsx", ".xls", ".csv")) or (table_lines >= 4 and table_lines / n_lines >= 0.45):
        shape = "table_or_data"
    elif link_lines >= 4 and link_lines / n_lines >= 0.5:
        shape = "link_list"
    elif n_lines >= 6 and bullet_or_heading / n_lines >= 0.65 and avg_line_len < 38:
        shape = "outline"
    else:
        shape = "prose"

    return {
        "detected_language": lang,
        "content_shape": shape,
        "clean_char_count": clean_chars,
        "page_count": page_count,
        "section_count": len(sections),
        "table_count": table_count,
        "numeric_fact_count": numeric_facts,
        "has_speaker_notes": has_speaker_notes,
        "estimated_spoken_seconds": estimate_spoken_seconds(plain, lang),
        "vision_status": compute_vision_status(img_summary, image_status=image_status),
        "image_summary": img_summary,
    }


# ---------------------------------------------------------------------------
# Budget-aware context packing
# ---------------------------------------------------------------------------

def _tokenize_for_score(text: str) -> Counter[str]:
    """Lightweight mixed CJK-bigram + Latin-word tokenizer for lexical scoring."""
    tokens: Counter[str] = Counter()
    lower = text.lower()
    for m in _LATIN_WORD_RE.finditer(lower):
        w = m.group(0)
        if len(w) >= 2:
            tokens[w] += 1
    # CJK bigrams capture Chinese/Japanese/Korean terms without a segmenter.
    cjk_runs = re.findall(r"[\u3040-\u30ff\u4e00-\u9fff\uac00-\ud7af]{2,}", lower)
    for run in cjk_runs:
        for i in range(len(run) - 1):
            tokens[run[i:i + 2]] += 1
    return tokens


def _lexical_score(query_tokens: Counter[str], title: str, text: str) -> float:
    if not query_tokens:
        return 0.0
    title_toks = _tokenize_for_score(title)
    body_toks = _tokenize_for_score(text)
    score = 0.0
    for tok, q_weight in query_tokens.items():
        if tok in title_toks:
            score += 3.0 * q_weight
        if tok in body_toks:
            score += (1.0 + math.log1p(body_toks[tok])) * q_weight
    return score


def _render_section_text(sec: dict[str, Any]) -> str:
    parts: list[str] = []
    if sec["title"]:
        hashes = "#" * max(1, min(6, sec["level"] or 2))
        parts.append(f"{hashes} {sec['title']}")
    if sec["text"]:
        parts.append(sec["text"])
    if sec.get("speaker_notes"):
        parts.append(f"### Notes\n{sec['speaker_notes']}")
    return "\n\n".join(parts).strip()


def _compress_section_text(text: str, budget: int) -> str:
    """Keep the opening + highest-fact-density paragraphs + closing within budget."""
    if len(text) <= budget:
        return text
    paragraphs = [p.strip() for p in re.split(r"\n{2,}", text) if p.strip()]
    if len(paragraphs) <= 1:
        return text[: max(0, budget - 1)].rstrip() + "…"

    # Score middle paragraphs by numeric/table density so data facts survive compression.
    selected_idx: list[int] = [0]
    used = len(paragraphs[0])
    if len(paragraphs) > 1 and used + len(paragraphs[-1]) + 2 <= budget:
        selected_idx.append(len(paragraphs) - 1)
        used += len(paragraphs[-1]) + 2

    middle = [
        (i, len(_NUMERIC_FACT_RE.findall(p)) * 3 + (5 if "|" in p else 0) + min(len(p), 300) / 300.0)
        for i, p in enumerate(paragraphs[1:-1], start=1)
    ]
    middle.sort(key=lambda x: x[1], reverse=True)
    for i, _ in middle:
        p = paragraphs[i]
        if used + len(p) + 2 <= budget:
            selected_idx.append(i)
            used += len(p) + 2

    selected_idx.sort()
    rendered = "\n\n".join(paragraphs[i] for i in selected_idx)
    if len(rendered) > budget:
        return rendered[: max(0, budget - 1)].rstrip() + "…"
    return rendered


def pack_context(
    markdown: str,
    *,
    max_chars: int = 8000,
    query: str | None = None,
    source_type: str = "",
    images: list[dict[str, Any]] | None = None,
    exclude_decorative: bool = True,
    retrieved_chunks: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Pack a document into a bounded, downstream-ready context bundle.

    Strategies:
      * ``full`` — cleaned document fits within ``max_chars``; returned whole.
      * ``query_sections`` — long doc + ``query``; selects the highest-scoring
        complete sections (combining vector/hybrid retrieved chunks when
        available with lexical title+body matching), keeping document order.
      * ``structured_digest`` — long doc without ``query``; preserves full
        outline, opening, and conclusion, and allocates proportional budgets
        across sections while prioritizing data-rich paragraphs.

    Returned ``images`` are filtered (decorative excluded when requested) and
    aligned to the included sections so downstream never receives orphan images.
    """
    cleaned = clean_markdown(markdown, source_type=source_type)
    outline = extract_outline(cleaned)
    all_images = list(images or [])
    if exclude_decorative:
        usable_images = [
            im for im in all_images
            if not (
                im.get("is_decorative")
                if im.get("is_decorative") is not None
                else is_decorative_image(
                    category=im.get("category") or "",
                    width=im.get("width"),
                    height=im.get("height"),
                )
            )
        ]
    else:
        usable_images = all_images

    sections = extract_sections(cleaned, usable_images)
    total_chars = len(cleaned)

    if total_chars <= max_chars:
        return {
            "strategy": "full",
            "truncated": False,
            "total_chars": total_chars,
            "returned_chars": total_chars,
            "outline": outline,
            "content": cleaned,
            "selected_section_indexes": [s["index"] for s in sections],
            "sections": sections,
            "images": usable_images,
        }

    # Build a compact outline header so downstream always sees global structure.
    outline_block = ""
    if outline:
        outline_lines = [
            f"{'  ' * max(0, item['level'] - 1)}- {item['title']}"
            for item in outline[:40]
        ]
        outline_block = "## Document Outline\n" + "\n".join(outline_lines)
        if len(outline_block) > max_chars // 4:
            outline_block = outline_block[: max_chars // 4].rstrip() + "…"

    body_budget = max(200, max_chars - (len(outline_block) + 2 if outline_block else 0))

    if not sections:
        trimmed = cleaned[:max_chars]
        return {
            "strategy": "structured_digest",
            "truncated": True,
            "total_chars": total_chars,
            "returned_chars": len(trimmed),
            "outline": outline,
            "content": trimmed,
            "selected_section_indexes": [],
            "sections": [],
            "images": usable_images,
        }

    q = (query or "").strip()
    usable_by_idx = {
        im["index"]: im for im in usable_images if isinstance(im.get("index"), int)
    }
    scored: list[tuple[int, float]] = []
    if q:
        q_tokens = _tokenize_for_score(q)
        chunk_texts = [
            (c.get("content") or "").strip()
            for c in (retrieved_chunks or [])
            if (c.get("content") or "").strip()
        ]
        for sec in sections:
            extra_parts: list[str] = []
            if sec.get("speaker_notes"):
                extra_parts.append(sec["speaker_notes"])
            for img_idx in sec.get("image_indexes") or []:
                im = usable_by_idx.get(img_idx)
                if im:
                    if im.get("description"):
                        extra_parts.append(im["description"])
                    if im.get("verbatim_text"):
                        extra_parts.append(im["verbatim_text"])
            searchable_body = (
                f"{sec['text']}\n" + "\n".join(extra_parts)
                if extra_parts
                else sec["text"]
            )
            score = _lexical_score(q_tokens, sec["title"], searchable_body)
            # Boost sections that contain retrieved semantic chunks.
            for rank, ch in enumerate(chunk_texts):
                probe = ch[:80]
                if probe and probe in sec["text"]:
                    score += 15.0 / (rank + 1)
            scored.append((sec["index"], score))

    if q and scored and max(s for _, s in scored) > 0.0:
        strategy = "query_sections"
        scored.sort(key=lambda x: (x[1], -x[0]), reverse=True)
        picked: list[int] = []
        used = 0
        for sec_idx, _ in scored:
            rendered = _render_section_text(sections[sec_idx])
            need = len(rendered) + (2 if picked else 0)
            if used + need <= body_budget:
                picked.append(sec_idx)
                used += need
            elif not picked:
                # Even the single best section exceeds budget: compress it.
                picked.append(sec_idx)
                break
        picked.sort()
        selected_sections = [sections[i] for i in picked]
        rendered_parts: list[str] = []
        remaining = body_budget
        for sec in selected_sections:
            r = _render_section_text(sec)
            if len(r) > remaining:
                r = _compress_section_text(r, remaining)
            rendered_parts.append(r)
            remaining = max(0, remaining - len(r) - 2)
    else:
        strategy = "structured_digest"
        # Preserve head, conclusion, and proportionally compressed middle sections.
        # If there are too many sections to give each a readable budget, select a
        # balanced subset that ALWAYS keeps section 0 (intro) and section n-1
        # (conclusion) plus the most information-dense middle sections so the
        # conclusion is never truncated away by the final max_chars cap.
        n = len(sections)
        min_readable = 140
        max_sections = max(2, body_budget // (min_readable + 2))
        if n > max_sections:
            kept_indices: set[int] = {0, n - 1}
            middle_ranked = sorted(
                range(1, n - 1),
                key=lambda i: (
                    sections[i].get("numeric_fact_count", 0) * 3
                    + sections[i].get("table_count", 0) * 5
                    + len(sections[i].get("image_indexes") or []) * 2
                    + min(sections[i].get("char_count", 0), 800) / 800.0
                ),
                reverse=True,
            )
            for idx in middle_ranked[: max(0, max_sections - 2)]:
                kept_indices.add(idx)
            picked = sorted(kept_indices)
        else:
            picked = [s["index"] for s in sections]

        selected_sections = [sections[i] for i in picked]
        rendered_sel = [_render_section_text(s) for s in selected_sections]
        sep_overhead = max(0, 2 * (len(selected_sections) - 1))
        usable_body_budget = max(80, body_budget - sep_overhead)
        k = len(selected_sections)
        # Give head (0) and tail (k-1) priority weight 1.5x so intro + conclusion stay rich.
        weights = [
            1.5 if (i == 0 or i == k - 1) else 1.0
            for i in range(k)
        ]
        total_w = sum(weights)
        rendered_parts = []
        for i, r in enumerate(rendered_sel):
            sec_budget = max(40, int(usable_body_budget * (weights[i] / total_w)))
            rendered_parts.append(_compress_section_text(r, sec_budget))

    body_text = "\n\n".join(p for p in rendered_parts if p).strip()
    if outline_block:
        packed_content = f"{outline_block}\n\n{body_text}".strip()
    else:
        packed_content = body_text
    if len(packed_content) > max_chars:
        packed_content = packed_content[: max(0, max_chars - 1)].rstrip() + "…"

    # Align images to the selected sections; if no section had anchored images,
    # fall back to the first usable images in document order.
    selected_img_idxs: set[int] = set()
    for sec in selected_sections:
        selected_img_idxs.update(sec.get("image_indexes") or [])
    if selected_img_idxs:
        aligned_images = [im for im in usable_images if im.get("index") in selected_img_idxs]
    else:
        aligned_images = usable_images

    return {
        "strategy": strategy,
        "truncated": True,
        "total_chars": total_chars,
        "returned_chars": len(packed_content),
        "outline": outline,
        "content": packed_content,
        "selected_section_indexes": picked,
        "sections": selected_sections,
        "images": aligned_images,
    }
