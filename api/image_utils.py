"""API-layer image helpers.

Formatting and deterministic visual-usability helpers shared across image
read routes, document profiling, and context packing.
"""
import math

DECORATIVE_CATEGORIES = frozenset({"qrcode", "banner", "decoration"})


def compute_aspect_ratio(w: int, h: int) -> str:
    """Compute a human-friendly aspect ratio string like '16:9' or '3:2'."""
    if not w or not h:
        return ""
    g = math.gcd(w, h)
    rw, rh = w // g, h // g
    # Snap to common ratios if close
    common = [(16, 9), (4, 3), (3, 2), (1, 1), (9, 16), (3, 4), (2, 3)]
    for cw, ch in common:
        if abs(rw / rh - cw / ch) < 0.05:
            return f"{cw}:{ch}"
    # If reduced ratio is too large, approximate
    if rw > 20 or rh > 20:
        ratio = w / h
        for cw, ch in common:
            if abs(ratio - cw / ch) < 0.1:
                return f"{cw}:{ch}"
        return f"{rw}:{rh}"
    return f"{rw}:{rh}"


def compute_orientation(w: int | None, h: int | None) -> str:
    """Classify image geometry for downstream layout placement.

    Distinguishes extreme strips (``ultra_wide`` banners/dividers and
    ``ultra_tall`` stitched long screenshots) from standard landscape,
    portrait, and square images.
    """
    if not w or not h or w <= 0 or h <= 0:
        return "unknown"
    ratio = w / h
    if ratio >= 3.5:
        return "ultra_wide"
    if ratio <= 1.0 / 3.0:
        return "ultra_tall"
    if 0.85 <= ratio <= 1.18:
        return "square"
    return "landscape" if w > h else "portrait"


def is_decorative_image(
    *,
    category: str = "",
    width: int | None = None,
    height: int | None = None,
) -> bool:
    """Deterministic usability filter for decorative / non-content images.

    Returns True for QR codes, follow banners, dividers, thin strips, and
    tiny icon-sized assets that pollute downstream visual layouts.
    """
    cat = (category or "").strip().lower()
    if cat in DECORATIVE_CATEGORIES:
        return True
    if width and height and width > 0 and height > 0:
        # Thin horizontal divider or social banner strip
        if height <= 120 and (width / height) >= 4.5:
            return True
        # Tiny icon / badge (unless explicitly recognized as data/content)
        if max(width, height) < 160 and cat not in {"chart", "diagram", "table", "cover"}:
            return True
    return False
