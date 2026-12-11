"""Resolve the vision output language for prompts.

Supports per-request locale overrides (from ``X-Language`` / ``Accept-Language``
or explicit ingest/enrich parameters) with fallback to the deployment default
``vision_default_language`` (env ``VISION_DEFAULT_LANGUAGE``: ``zh`` domestic,
``en`` overseas). Every candidate is validated as a BCP-47-shaped locale token
before reaching an LLM prompt so untrusted headers or misconfigured env values
can never inject arbitrary text into prompts.
"""
from __future__ import annotations

import re

from config import get_settings

# ``\Z`` (not ``$``) anchors the end so a trailing newline can't slip
# through even if the ``.strip()`` below is ever removed: Python's ``$``
# matches just before a final ``\n`` (so "en\n" would pass), ``\Z`` does
# not. Defense-in-depth — ``.strip()`` is the first layer, this is the second.
_LOCALE_RE = re.compile(r"^[A-Za-z]{2,3}(-[A-Za-z0-9]{2,8})*\Z")

_NAMES = {
    "en": "English", "zh": "Chinese", "pt": "Portuguese", "es": "Spanish",
    "fr": "French", "de": "German", "ja": "Japanese", "ko": "Korean",
    "it": "Italian", "ru": "Russian",
}


def parse_locale(raw: str | None) -> str | None:
    """Extract and validate the highest-priority BCP-47 locale tag from a
    header or parameter (e.g. ``"ja-JP,ja;q=0.9,en;q=0.8"`` -> ``"ja-JP"``).

    Returns ``None`` when ``raw`` is empty, wildcard (``*``), or invalid.
    """
    if not raw or not isinstance(raw, str):
        return None
    for part in raw.split(","):
        token = part.split(";", 1)[0].strip().replace("_", "-")
        if not token or token == "*":
            continue
        if _LOCALE_RE.match(token):
            return token[:32]
    return None


def resolve_language(locale: str | None = None) -> str:
    """Return the effective vision output language as a prompt-ready name.

    Uses ``locale`` when provided and valid (BCP-47); otherwise falls back to
    ``settings.vision_default_language``. A misconfigured (non-locale) default
    never reaches the prompt — it falls back to ``"English"``.
    """
    candidate = parse_locale(locale)
    if candidate is None:
        raw_default = get_settings().vision_default_language.strip()
        candidate = raw_default if _LOCALE_RE.match(raw_default) else "en"
    primary = candidate.split("-", 1)[0].lower()
    return _NAMES.get(primary, candidate)
