import base64
from dataclasses import dataclass
import json
import logging
import re

from openai import (
    AsyncOpenAI,
    BadRequestError,
    InternalServerError,
    NotFoundError,
    RateLimitError,
)

from infra.circuit_breaker import CircuitOpenError, get_breaker
from parsers.image_metadata import detect_mime_type
from vision.budget import get_cost_tracker
from vision.language import resolve_language

logger = logging.getLogger(__name__)

IMAGE_CATEGORIES = frozenset({
    "chart", "diagram", "table", "photo", "screenshot",
    "illustration", "cover", "qrcode", "banner", "decoration", "unknown",
})
DECORATIVE_CATEGORIES = frozenset({"qrcode", "banner", "decoration"})

_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*\n?(.*?)\n?\s*```$", re.DOTALL | re.IGNORECASE)


@dataclass(frozen=True)
class VisionDescription:
    """Structured result of describing a document-embedded image."""
    description: str
    category: str = "unknown"
    verbatim_text: str = ""
    language: str = ""


def _describe_system_prompt(language: str, *, detail: str = "standard") -> str:
    if detail == "detailed":
        desc_guidance = (
            "In 3-5 factual sentences, describe the main subject, characters/objects, "
            "actions, key visual details, and any data trends or narrative event shown "
            "so a reader who cannot see the image understands the full scene or chart."
        )
    else:
        desc_guidance = (
            "In 1-3 factual sentences, describe (1) what the image is and its main subject; "
            "(2) the concrete facts, comparisons, numbers, or narrative content shown — "
            "not just its vague role in the article."
        )
    return (
        "You are a factual document-image analyzer for downstream content & knowledge workflows. "
        f"Respond in {language} for the description, returning ONLY a valid JSON object (no markdown commentary) with keys:\n"
        '- "category": one of ["chart", "diagram", "table", "photo", "screenshot", '
        '"illustration", "cover", "qrcode", "banner", "decoration", "unknown"]\n'
        f'- "description": MUST be written strictly in {language} (even if text inside the '
        f"image or surrounding document context is in another language). {desc_guidance}\n"
        '- "verbatim_text": transcribe the key readable titles, headings, axis labels, '
        "data figures, or dialogue text in their ORIGINAL language (do NOT translate; "
        'use "" if there is no meaningful readable text).\n'
        "Rules:\n"
        f'- The "description" field MUST be written strictly in {language}.\n'
        "- Classify QR codes, social follow banners, dividers, logos-only footers, and pure "
        'ornamental graphics as "qrcode", "banner", or "decoration".\n'
        "- Preserve exact Arabic numerals, units, percentages, and proper nouns visible in the image.\n"
        "- Only describe what is visibly present; never invent unseen facts or speculate."
    )


def _parse_vision_json(raw: str) -> tuple[str, str, str]:
    """Parse structured JSON from VLM output, falling back gracefully to plain text."""
    text = (raw or "").strip()
    if not text:
        return "", "unknown", ""

    candidate = text
    m = _CODE_FENCE_RE.match(candidate)
    if m:
        candidate = m.group(1).strip()

    # Try direct JSON parse, or locate the first {...} object if model wrapped preamble.
    parsed = None
    for slice_text in (candidate, _extract_json_object(candidate)):
        if not slice_text:
            continue
        try:
            obj = json.loads(slice_text)
            if isinstance(obj, dict):
                parsed = obj
                break
        except Exception:
            continue

    if parsed is None:
        return text, "unknown", ""

    desc = str(parsed.get("description") or "").strip()
    cat = str(parsed.get("category") or "unknown").strip().lower()
    if cat not in IMAGE_CATEGORIES:
        cat = "unknown"
    verbatim = str(parsed.get("verbatim_text") or "").strip()
    if verbatim.lower() in {"(no text)", "none", "n/a"}:
        verbatim = ""
    if not desc and verbatim:
        desc = verbatim
    return desc, cat, verbatim


def _extract_json_object(text: str) -> str:
    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end > start:
        return text[start:end + 1]
    return ""


# Vision-native parser prompt. Dual output: semantic description for
# downstream RAG / video-script use, plus verbatim text so callers
# that need exact strings (slogans, numbers, names) don't lose them
# to VLM paraphrasing. Markdown structure is intentional — handler
# stores it as-is and the splitter / chunker treat headings as
# section breaks.
def _parse_system_prompt(language: str) -> str:
    return (
        "You are a document-image parser. Given an image, output markdown:"
        "\n\n## Description\n"
        f"<1-3 sentences in {language} describing the image's core content, "
        "type and purpose, e.g. 'A bar chart comparing Q1 and Q2 revenue.'>"
        "\n\n## Verbatim\n"
        "<Transcribe ALL readable text in the image in its ORIGINAL language "
        "(do NOT translate), in visual order; preserve tables as markdown "
        "tables; if there is no text, write '(no text)'.>"
        "\n\nRules:"
        "\n- Do not invent content not present in the image; if unsure, write "
        "'uncertain'."
        "\n- Do not explain your reasoning."
        "\n- Start directly with '## Description', with no preamble."
    )


def _build_user_text(
    context: str = "", section_title: str = "", alt: str = "",
    *, language: str = "",
) -> str:
    """Build contextual user prompt from available metadata."""
    parts: list[str] = []
    if section_title:
        parts.append(f"The image is from the article section \"{section_title}\".")
    if alt:
        parts.append(f"Original image caption: {alt}.")
    if context:
        trimmed = context[:500] if len(context) > 500 else context
        parts.append(f"Surrounding text: {trimmed}")
    if not parts:
        parts.append("Judge based on the image content.")
    if language:
        parts.append(f'Write the JSON "description" field strictly in {language}.')
    return "\n".join(parts)


def _model_unavailable(exc: BaseException) -> bool:
    """True when the error is about the model itself (retired, missing,
    throttled, or down) rather than the request, so a different model
    may succeed."""
    if isinstance(exc, (NotFoundError, RateLimitError, InternalServerError)):
        return True
    return isinstance(exc, BadRequestError) and "offline" in str(exc).lower()


class VisionClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        model: str,
        fallback_model: str = "",
        disable_thinking: bool = False,
    ):
        self._model = model
        self._fallback_model = fallback_model
        self._extra_body = {"enable_thinking": False} if disable_thinking else None
        self.is_configured = bool(base_url)
        if self.is_configured:
            self._client = AsyncOpenAI(base_url=base_url, api_key=api_key)
        else:
            self._client = None

    @classmethod
    def from_settings(cls) -> "VisionClient":
        from config import get_settings

        cfg = get_settings()
        return cls(
            base_url=cfg.vision_base_url,
            api_key=cfg.vision_api_key.get_secret_value(),
            model=cfg.vision_model,
            fallback_model=cfg.vision_fallback_model,
            disable_thinking=cfg.vision_disable_thinking,
        )

    async def _complete(self, messages: list[dict], max_tokens: int):
        """One chat completion, retried once on the fallback model when
        the primary model is unavailable. Runs inside the breaker, so a
        fallback success counts as a success."""
        kwargs = {"messages": messages, "max_tokens": max_tokens}
        if self._extra_body:
            kwargs["extra_body"] = self._extra_body
        try:
            return await self._client.chat.completions.create(
                model=self._model, **kwargs,
            )
        except Exception as exc:
            if not self._fallback_model or not _model_unavailable(exc):
                raise
            logger.warning(
                "Vision model %s unavailable (%s); retrying with %s",
                self._model, type(exc).__name__, self._fallback_model,
            )
            return await self._client.chat.completions.create(
                model=self._fallback_model, **kwargs,
            )

    async def describe_structured(
        self,
        image_bytes: bytes,
        context: str = "",
        section_title: str = "",
        alt: str = "",
        *,
        language: str | None = None,
        detail: str = "standard",
    ) -> VisionDescription | None:
        """Describe an image with structured category, description, and verbatim text.

        Returns ``None`` on failure or when unconfigured / non-image bytes.
        """
        if not self._client:
            return None
        mime = detect_mime_type(image_bytes)
        if not mime.startswith("image/"):
            logger.warning("Skipping non-image data (detected %s)", mime)
            return None
        lang = resolve_language(language)
        b64 = base64.b64encode(image_bytes).decode()
        user_text = _build_user_text(context, section_title, alt, language=lang)
        max_tokens = 650 if detail == "detailed" else 350
        messages = [
            {"role": "system", "content": _describe_system_prompt(lang, detail=detail)},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": user_text},
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:{mime};base64,{b64}"},
                    },
                ],
            },
        ]
        try:
            resp = await get_breaker("vision").call(
                self._complete, messages, max_tokens,
            )
            get_cost_tracker().record(purpose="describe")
            raw = (resp.choices[0].message.content or "").strip()
            desc, cat, verbatim = _parse_vision_json(raw)
            if not desc:
                return None
            return VisionDescription(
                description=desc,
                category=cat,
                verbatim_text=verbatim,
                language=lang,
            )
        except CircuitOpenError:
            # Vision is non-critical (image descriptions are metadata).
            # Fail soft so the overall document still completes.
            logger.warning("Vision circuit open; skipping describe")
            return None
        except Exception:
            logger.exception("Vision LLM call failed")
            return None

    async def describe(
        self,
        image_bytes: bytes,
        context: str = "",
        section_title: str = "",
        alt: str = "",
        *,
        language: str | None = None,
        detail: str = "standard",
    ) -> str:
        """Describe an image using the vision LLM.

        Returns a short factual description string, or empty string on failure.
        """
        result = await self.describe_structured(
            image_bytes,
            context=context,
            section_title=section_title,
            alt=alt,
            language=language,
            detail=detail,
        )
        return result.description if result else ""

    async def parse_image(
        self,
        image_bytes: bytes,
        *,
        max_tokens: int = 1500,
        language: str | None = None,
    ) -> str:
        """Whole-image markdown extraction for vision-native parser.

        Returns markdown with ``## Description`` + ``## Verbatim`` sections,
        or empty string when the VLM itself returns no content. Caller is
        responsible for treating empty as "vision didn't help, registry
        should fall back".

        Failures (breaker open / API error) are *raised* (not returned as
        empty) so the worker
        handler's per-attempt fallback chain can route to the next
        engine — different from ``describe()`` which fails soft for
        post-parse enrichment.
        """
        if not self._client:
            raise RuntimeError("VisionClient not configured")
        mime = detect_mime_type(image_bytes)
        if not mime.startswith("image/"):
            raise ValueError(f"not an image: detected mime {mime!r}")
        lang = resolve_language(language)
        b64 = base64.b64encode(image_bytes).decode()
        messages = [
            {"role": "system", "content": _parse_system_prompt(lang)},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": f"Parse this image as instructed. Write ## Description strictly in {lang}."},
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:{mime};base64,{b64}"},
                    },
                ],
            },
        ]
        # Don't suppress here — let the parser's caller (handler with
        # per-attempt fallback) see real exceptions and route around.
        resp = await get_breaker("vision").call(
            self._complete, messages, max_tokens,
        )
        get_cost_tracker().record(purpose="parse")
        return (resp.choices[0].message.content or "").strip()
