from dataclasses import dataclass, field
from abc import ABC, abstractmethod
from typing import ClassVar

from api.errors import ErrorCode
from parsers.image_ref import ImageRef


class PermanentParseError(Exception):
    """Marker: this file/URL cannot be parsed by *any* engine, and
    retrying with the same engine won't help either.

    The worker handler short-circuits on this — marks the doc failed
    immediately and returns success to the queue, so:
      * no fallback attempts in this attempt (chain is futile)
      * no queue retries (next attempt would hit the same wall)
      * no dead-task alert noise (operator has nothing to action)

    Use sparingly: only for truly hopeless cases where you can prove
    the failure is content-intrinsic, not infrastructure-transient.
    Examples:
      * URL on a known anti-bot blacklist (parsers/url/_blacklist.py)
      * file claims one extension but bytes match a blocked family
        (we currently reject those at the API gate, not here)

    For ambiguous failures (network, library bug, edge case) keep
    raising the original exception — handler's per-attempt fallback
    + queue retry exists exactly for those.
    """
    # Frontend-facing error code the worker persists on the failed doc
    # (the worker reads this in a follow-up task).
    # Subclasses and UnparseableUrlError override this with a more specific
    # code; this base value is the catch-all fallback.
    error_code: ClassVar[int] = ErrorCode.PARSE_UNRESOLVABLE


class AntiBotBlockedError(PermanentParseError):
    """Page blocked by an anti-bot / CAPTCHA / login wall; content is not retrievable.

    Inherits PermanentParseError → worker skips fallback, skips queue retry,
    and suppresses dead-task alerts. Parallel to UnparseableUrlError, but the
    semantic is specifically "blocked by the site" rather than "unsupported URL
    pattern".
    """
    error_code: ClassVar[int] = ErrorCode.LINK_ANTIBOT_BLOCKED


class LoginRequiredError(PermanentParseError):
    """Page needs login / access permission the fetcher doesn't have
    (login wall, feishu 无权限 doc, private page).

    Inherits PermanentParseError → worker skips fallback, skips queue retry,
    and suppresses dead-task alerts (login/permission won't materialise
    between attempts). Kept distinct from AntiBotBlockedError so the user is
    told to log in / upload the file (1502) rather than "blocked by
    verification" (1503) — and never mis-reported as "no readable text"
    (EMPTY_CONTENT 1202). See vectoria-parse-error-contract.md §1.
    """
    error_code: ClassVar[int] = ErrorCode.LINK_LOGIN_REQUIRED


class PageNotFoundError(PermanentParseError):
    """HTTP 404 / 410 — the resource is gone, not blocked.

    Inherits PermanentParseError → same short-circuit (no fallback engine, no
    queue retry, no dead-task alert; a dead link is the submitter's problem,
    not an infra one). Kept distinct from AntiBotBlockedError so the failure
    reason is honest ("page not found" vs "anti-bot") and so a 404 never trips
    the per-domain anti-bot cooldown. Raised by ``parsers.url._handlers.
    raise_if_gone`` from every fetch tier (curl_cffi / httpx / playwright) so a
    site's error-page boilerplate is never scraped and stored as content.
    """
    error_code: ClassVar[int] = ErrorCode.LINK_PAGE_GONE


class LinkForbiddenError(PermanentParseError):
    """HTTP 403 Forbidden that survived browser fallback and isn't anti-bot/login."""
    error_code: ClassVar[int] = ErrorCode.LINK_FORBIDDEN


@dataclass
class ParseResult:
    content: str          # Markdown text
    title: str = ""
    image_urls: list[str] | None = None  # URLs for deferred download
    # Parsers that produce embedded images (mineru, docx-native, etc.)
    # populate this list with lazy factories. Downstream uses
    # ``api.image_stream.stream_upload_and_store_refs`` (ingest path)
    # or ``stream_upload_refs`` (/analyze) to upload with a
    # bounded-concurrency release-as-you-go loop so peak memory stays
    # O(concurrency × avg_image_size) instead of O(total_image_bytes).
    image_refs: list[ImageRef] = field(default_factory=list)
    # When True AND content length (post-.strip()) is below
    # cfg.min_content_chars AND image_urls is non-empty, the worker
    # treats the doc as ``image_only`` (completed, but index_document skipped)
    # instead of ``failed``. Only handlers whose data source is
    # structured (API-backed or reliable structured DOM) should opt in;
    # HTML-scraped handlers must keep this False so silent anti-bot
    # failures don't get laundered into valid docs.
    allow_image_only: bool = False
    # Source-doc page/slide count when the parser sees it cheaply
    # (e.g. PPTX slide count after .ppt→.pptx conversion). NULL for
    # non-paginated formats. For PDF/PPTX uploaded directly, the
    # upload path populates page_count at gate time and parsers don't
    # need to re-emit it here.
    page_count: int | None = None
    # Repair actions a sanitizer applied before parsing (e.g. WPS
    # dangling image rel cleanup in docx_repair). Carried back here
    # so the parent process can bump PARSE_REPAIRS_TOTAL — prometheus
    # counters incremented inside the parser subprocess pool don't
    # survive the pickle roundtrip into the worker's metrics process.
    # Strings (not RepairAction dataclasses) to keep ParseResult free
    # of parser-specific imports.
    repair_kinds: list[str] = field(default_factory=list)


class BaseParser(ABC):
    engine_name: ClassVar[str] = ""
    supported_types: ClassVar[list[str]] = []  # file extensions like ".pdf", or ["url"]

    @classmethod
    def is_available(cls) -> bool:
        return True

    @classmethod
    def is_configured(cls) -> bool:
        """Static half of ``is_available``: False when the engine can never
        run in this deployment (no endpoint / credentials), regardless of
        transient state such as an open breaker. ``fallback_chain`` skips
        such engines so a deliberately absent one can't mask the real
        failure, or turn an empty result into a retry loop."""
        return True

    @abstractmethod
    async def parse(self, source: bytes | str, filename: str = "", **kwargs) -> ParseResult:
        ...
