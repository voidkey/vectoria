"""Task handlers — the actual work that runs in worker processes.

Each handler receives a `payload` dict (deserialized from the task row) and
runs the heavy I/O: splitting, embedding, vector upsert, vision analysis,
image downloads, etc.

These are the same operations that previously ran inside
`asyncio.create_task()` in the API process. Extracting them here means:
  - A crash or OOM only affects the worker, not the API.
  - A failed run is retried automatically (the queue handles this).
  - Progress and timing are tracked via the tasks table.
"""

import asyncio
import logging
import sys
import traceback

from sqlalchemy import select

from config import get_settings
from db.base import get_session
from db.helpers import load_doc, update_doc
from db.models import Document, DocumentImage, KnowledgeBase
from infra.metrics import (
    DOCUMENT_OUTCOMES, PARSE_EMPTY_TOTAL, PARSE_FALLBACK_TOTAL, observe_parse,
)
from api.errors import ErrorCode
from api.doc_title import title_from_url
from parsers.base import PermanentParseError
from parsers.image_metadata import extract_metadata_into_refs
from parsers.registry import registry
# Imported at module scope (not lazily) so the capture handler's collaborators
# are patchable at ``worker.handlers.<name>`` in tests.
from api.image_stream import stream_upload_and_store_refs
from api.url_validation import reresolve_and_check_ssrf
from parsers.url._browser import parse_session
from parsers.capture.orchestrator import CaptureOutcome, run_capture
from worker.queue import enqueue
from rag.embedder import get_embedder
from splitter.splitter import Splitter
from storage import get_storage
from vectorstore.base import ChunkData
from vectorstore.pgvector import PgVectorStore

import httpx
from infra.circuit_breaker import CircuitOpenError

# Exceptions that signify the *upstream / dependency* failed —
# the file itself is fine, just the engine couldn't reach its
# external dep (mineru HTTP, vision API, etc.) or the breaker is
# open. Triggers per-attempt engine fallback in
# ``handle_parse_document`` rather than wasting all 3 queue retries
# on the same broken upstream. File-level errors (malformed bytes,
# parser logic) intentionally do not match — falling back to a
# different engine wouldn't help.
_DEP_LEVEL_ERRORS: tuple[type[BaseException], ...] = (
    httpx.TimeoutException,   # connect / read / write / pool timeouts
    httpx.NetworkError,       # connect / read / write / close errors
    CircuitOpenError,         # this engine's breaker is OPEN
    asyncio.TimeoutError,     # asyncio-side wall-clock cuts
)


def _parse_error_code(exc: BaseException | None, *, is_url: bool) -> int:
    """Map any parse-stage exception to a frontend error code.

    A total function over the exception types the worker can see:
      * a PermanentParseError returns the code it carries (blacklist /
        anti-bot / 404 etc.), falling back to PARSE_UNRESOLVABLE;
      * a URL fetch timeout / network error → LINK_FETCH_TIMEOUT;
      * anything else → a retryable PARSE_ERROR.

    The dedicated ``except PermanentParseError`` sites read ``e.error_code``
    directly; this classifier is used at the terminal re-raise site where
    the exception type isn't statically known (``last_exc``).
    """
    if isinstance(exc, PermanentParseError):
        return getattr(exc, "error_code", ErrorCode.PARSE_UNRESOLVABLE)
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, httpx.TimeoutException)):
        return ErrorCode.LINK_FETCH_TIMEOUT if is_url else ErrorCode.PARSE_TIMEOUT
    if is_url and isinstance(exc, httpx.NetworkError):
        return ErrorCode.LINK_FETCH_TIMEOUT
    return ErrorCode.PARSE_ERROR


def _is_corrupt_source_file(raw: bytes | str, filename: str) -> bool:
    """Detect structurally corrupt PDF or OOXML ZIP files after parsing fails/empties."""
    if not isinstance(raw, bytes) or not raw:
        return False
    lower = (filename or "").lower()
    if lower.endswith(".pdf"):
        from api.pdf_inspect import is_pdf_corrupted
        return is_pdf_corrupted(raw)
    if lower.endswith((".pptx", ".xlsx", ".docx")):
        # Only inspect OOXML zip integrity if bytes claim to be a zip container
        # (legacy OLE2 .doc renamed to .docx is handled by LibreOffice).
        if raw.startswith(b"PK"):
            import io
            import zipfile
            try:
                with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                    if not zf.namelist():
                        return True
            except zipfile.BadZipFile:
                return True
        elif lower.endswith((".pptx", ".xlsx")):
            return True
    return False


logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Handler registry
# ---------------------------------------------------------------------------

HANDLERS: dict[str, object] = {}  # task_type -> async handler callable


def _register(name: str):
    def decorator(fn):
        HANDLERS[name] = fn
        return fn
    return decorator


async def dispatch(task_type: str, payload: dict) -> None:
    handler = HANDLERS.get(task_type)
    if handler is None:
        raise ValueError(f"Unknown task type: {task_type}")
    await handler(payload)


# ---------------------------------------------------------------------------
# parse_document
# ---------------------------------------------------------------------------

@_register("parse_document")
async def handle_parse_document(payload: dict) -> None:
    """Fetch source, parse to markdown, upload inline images, then fan out.

    This runs everything the API ``_ingest`` used to do synchronously.
    Moving it here lets the API return a ``queued`` response in ~ms
    instead of holding the request open while MinerU/docling chew on
    a large PDF.

    Terminal outcomes are classified:
      * content below threshold (``min_content_chars``) + no images
        OR handler didn't opt in → ``failed`` / ``empty_content``
      * content below threshold + images + handler opted in via
        ``ParseResult.allow_image_only`` → ``completed`` /
        ``image_only`` (indexing skipped, image pipeline still runs)
      * content above ``max_content_chars`` → ``failed`` / ``too_large``
      * other exceptions → re-raised so the queue retries with backoff
    """
    doc_id = payload["doc_id"]
    kb_id = payload["kb_id"]
    storage_key = payload.get("storage_key")
    source = payload["source"]
    filename = payload.get("filename", "")
    selected_engine = payload["selected_engine"]
    processing_profile = payload.get("processing_profile") or "full"
    language = payload.get("language")
    vision_detail = payload.get("vision_detail")
    run_vision_override = payload.get("run_vision")
    run_index_override = payload.get("run_index")

    # Guard: the doc may have been deleted, or a prior attempt may have
    # already completed this work. Don't re-parse or double-enqueue.
    async with get_session() as session:
        result = await session.execute(
            select(Document).where(Document.id == doc_id),
        )
        doc = result.scalar_one_or_none()
    if doc is None:
        logger.info("parse_document: doc %s missing, skipping", doc_id)
        return
    if not language:
        language = getattr(doc, "language", None)
    # Allow re-parse when upgrading a metadata_only doc via /enrich (content empty).
    if doc.status in ("completed", "indexing") and not payload.get("force"):
        logger.info(
            "parse_document: doc %s already past parse (%s), skipping",
            doc_id, doc.status,
        )
        return

    await update_doc(doc_id, status="parsing")

    # Fetch the source bytes (file) or URL string.
    if storage_key:
        obj_storage = await get_storage()
        raw: bytes | str = await obj_storage.get(storage_key)
    else:
        raw = source

    # Last-resort title when no parser reports one. For uploads the
    # source is already a filename; for URL ingest it's the raw URL,
    # which for mobile share links is mostly tracking parameters —
    # strip those back down to host + path (matches the placeholder the
    # API seeded at enqueue time).
    source_title = source if storage_key else title_from_url(source)

    # Per-attempt engine fallback. selected_engine is just the upload-time
    # preference; on *any* exception we try the next engine in
    # registry.fallback_chain rather than declaring the file dead — a
    # different parser may not depend on the broken upstream (mineru
    # HTTP vs pdfium in-process) or may not have the same library
    # sharp edge (python-pptx vs markitdown). Cost: one extra attempt
    # per failure, bounded by chain length (≤ 3).
    #
    # We also fall back when a parser *succeeds but returns empty
    # content* (see ``last_was_empty`` below). Office native parsers
    # (docx_parser / pptx_parser / xlsx_parser) catch internal
    # exceptions and return ``ParseResult(content="")`` rather than
    # raising — without this branch, that gets misclassified as a
    # terminal empty_content failure even though markitdown might
    # have parsed the same file via a different code path. The
    # opportunity cost of one extra attempt is small; the win is
    # not silently losing files to library quirks.
    #
    # _DEP_LEVEL_ERRORS still has a meaning: those are *definitely*
    # transient and worth distinguishing in logs. Anything else is a
    # parser-level failure that *might* be specific to that engine —
    # we fall back optimistically. Either way the diagnostic
    # distinction stays in WARN logs so operators can tell apart
    # "network glitch" from "library bug on this file".
    #
    # The chain is computed lazily on the first failure so the happy
    # path doesn't pay for a registry call.
    cfg = get_settings()
    parse_result = used_engine = None
    last_exc: BaseException | None = None
    last_trace = ""               # captured inside except → safe to use later
    last_was_empty = False        # distinguishes "all engines returned empty" terminal
    tried_engines: set[str] = set()
    engine_name: str | None = selected_engine
    fallback_queue: list[str] | None = None
    while engine_name is not None:
        try:
            parser = registry.get_by_engine(engine_name)
        except ValueError:
            parser = None         # not registered — fall through to next
        if parser is not None:
            tried_engines.add(engine_name)
            try:
                async with observe_parse(engine_name):
                    if language:
                        candidate = await parser.parse(raw, filename=filename, language=language)
                    else:
                        candidate = await parser.parse(raw, filename=filename)
                # "Useful" = either has enough text content, or is an
                # opted-in image-only handler with images to download.
                # Anything else is treated like a parser failure for
                # fallback purposes — the next engine in the chain may
                # do better via a different code path.
                stripped_len = len(candidate.content.strip())
                useful = (
                    stripped_len >= cfg.min_content_chars
                    or (candidate.allow_image_only and bool(candidate.image_urls))
                )
                if useful:
                    parse_result = candidate
                    used_engine = engine_name
                    if engine_name != selected_engine:
                        PARSE_FALLBACK_TOTAL.labels(
                            from_engine=selected_engine, to_engine=engine_name,
                        ).inc()
                        logger.warning(
                            "parse_document: doc=%s fell back from %s to %s "
                            "after failure(s); last error: %r",
                            doc_id, selected_engine, engine_name, last_exc,
                        )
                    break
                # Empty result — not an exception, but treat as "this
                # engine couldn't extract anything useful from this
                # file" and try the chain. Office native parsers
                # swallow library exceptions and return empty; without
                # this branch they bypass the markitdown fallback.
                last_exc, last_trace = None, ""
                last_was_empty = True
                logger.warning(
                    "parse_document: %s returned empty content for doc=%s "
                    "(%d chars); trying next engine",
                    engine_name, doc_id, stripped_len,
                )
            except PermanentParseError as e:
                # Permanent — no engine in the chain can save this, and
                # queue retry would just hit the same wall. Mark failed
                # and return success to the queue (no raise) so the
                # task doesn't accumulate dead-letter alerts.
                logger.warning(
                    "parse_document: %s permanent failure on doc=%s "
                    "(%s: %s); not falling back, not retrying",
                    engine_name, doc_id, type(e).__name__, e,
                )
                DOCUMENT_OUTCOMES.labels(outcome="permanent").inc()
                await update_doc(
                    doc_id, status="failed",
                    error_msg=f"Parsing failed: {e}"[:500],
                    error_type="permanent",
                    error_trace=traceback.format_exc(),
                    error_code=getattr(e, "error_code", ErrorCode.PARSE_UNRESOLVABLE),
                )
                return
            except _DEP_LEVEL_ERRORS as e:
                last_exc, last_trace = e, traceback.format_exc()
                last_was_empty = False
                logger.warning(
                    "parse_document: %s dep-level failure on doc=%s "
                    "(%s: %s); trying next engine",
                    engine_name, doc_id, type(e).__name__, e,
                )
            except Exception as e:
                last_exc, last_trace = e, traceback.format_exc()
                last_was_empty = False
                logger.warning(
                    "parse_document: %s parser-level failure on doc=%s "
                    "(%s: %s); trying next engine",
                    engine_name, doc_id, type(e).__name__, e,
                )

        if fallback_queue is None:
            fallback_queue = list(registry.fallback_chain(
                filename=filename,
                url=("" if storage_key else source),
                after=selected_engine,
            ))
        engine_name = fallback_queue.pop(0) if fallback_queue else None

    if parse_result is None:
        # Whole chain failed. Two terminal flavors based on what the
        # *last* attempt did:
        #   - last_was_empty: every engine returned empty content
        #     (Office native libs do this on internal errors). Mark
        #     terminal empty_content — same classification a single
        #     engine would have produced before fallback existed —
        #     and don't raise (queue retry won't help; same chain).
        #   - else: last attempt raised. Mark parse_error and re-
        #     raise so the queue retries with backoff; transient
        #     issues might clear.
        if last_was_empty:
            if storage_key and _is_corrupt_source_file(raw, filename or source):
                logger.warning(
                    "parse_document: corrupt file detected after empty chain doc=%s (%s)",
                    doc_id, filename or source,
                )
                PARSE_EMPTY_TOTAL.labels(engine=selected_engine).inc()
                DOCUMENT_OUTCOMES.labels(outcome="file_corrupted").inc()
                await update_doc(
                    doc_id, status="failed",
                    index_status="skipped",
                    error_msg="Uploaded file is corrupted or unreadable",
                    error_type="file_corrupted",
                    error_code=ErrorCode.FILE_CORRUPTED,
                )
                return
            doc_pages = getattr(doc, "page_count", None)
            is_scanned_pdf = (
                bool(storage_key)
                and (filename or source or "").lower().endswith(".pdf")
                and bool(tried_engines)
                and tried_engines.issubset({"pdfium", "markitdown"})
                and isinstance(doc_pages, int) and doc_pages > 0
            )
            if is_scanned_pdf:
                logger.warning(
                    "parse_document: scanned PDF without text layer doc=%s (tried=%s)",
                    doc_id, sorted(tried_engines),
                )
                PARSE_EMPTY_TOTAL.labels(engine=selected_engine).inc()
                DOCUMENT_OUTCOMES.labels(outcome="scanned_needs_ocr").inc()
                await update_doc(
                    doc_id, status="failed",
                    index_status="skipped",
                    error_msg="PDF has pages but no extractable text layer (scanned document requires OCR)",
                    error_type="scanned_needs_ocr",
                    error_code=ErrorCode.SCANNED_NEEDS_OCR,
                )
                return
            logger.warning(
                "parse_document: every engine returned empty content "
                "for doc=%s — terminal empty_content", doc_id,
            )
            PARSE_EMPTY_TOTAL.labels(engine=selected_engine).inc()
            DOCUMENT_OUTCOMES.labels(outcome="empty_content").inc()
            await update_doc(
                doc_id, status="failed",
                error_msg="Parsing returned empty or below-threshold content",
                error_type="empty_content",
                error_code=ErrorCode.EMPTY_CONTENT,
            )
            return
        if (
            storage_key
            and not isinstance(last_exc, _DEP_LEVEL_ERRORS)
            and _is_corrupt_source_file(raw, filename or source)
        ):
            logger.warning(
                "parse_document: corrupt file caused terminal parse failure doc=%s (%s): %r",
                doc_id, filename or source, last_exc,
            )
            DOCUMENT_OUTCOMES.labels(outcome="file_corrupted").inc()
            await update_doc(
                doc_id, status="failed",
                index_status="skipped",
                error_msg="Uploaded file is corrupted or unreadable",
                error_type="file_corrupted",
                error_code=ErrorCode.FILE_CORRUPTED,
            )
            return
        logger.error(
            "parse_document: all engines in chain failed for doc=%s: %r",
            doc_id, last_exc,
        )
        DOCUMENT_OUTCOMES.labels(outcome="parse_error").inc()
        await update_doc(
            doc_id, status="failed",
            error_msg=f"Parsing failed: {last_exc}"[:500],
            error_type="parse_error",
            error_trace=last_trace,
            error_code=_parse_error_code(last_exc, is_url=not storage_key),
        )
        raise last_exc  # type: ignore[misc]
    assert used_engine is not None  # parse_result is set ⇒ used_engine is too

    # Drop the source bytes ASAP; the parser may have materialised them
    # into structures held on parse_result but `raw` itself can go.
    raw = None  # noqa: F841

    raw_content = parse_result.content
    if len(raw_content) > cfg.max_content_chars:
        logger.warning(
            "parse_document: content too large (%d > %d) doc=%s",
            len(raw_content), cfg.max_content_chars, doc_id,
        )
        DOCUMENT_OUTCOMES.labels(outcome="too_large").inc()
        await update_doc(
            doc_id, status="failed",
            index_status="skipped",
            error_msg=(
                f"Parsed content exceeds {cfg.max_content_chars} characters"
            ),
            error_type="too_large",
            error_code=ErrorCode.CONTENT_TOO_LARGE,
        )
        return

    from parsers.postprocess import clean_markdown, rewrite_image_anchors
    content = clean_markdown(
        raw_content,
        source_type=("file" if storage_key else "url"),
    )
    stripped_len = len(content.strip())

    download_payload = {
        "kb_id": kb_id, "doc_id": doc_id,
        "source_url": source,
        "image_urls": parse_result.image_urls,
        "processing_profile": processing_profile,
        **({"language": language} if language else {}),
        **({"vision_detail": vision_detail} if vision_detail else {}),
        **({"run_vision": bool(run_vision_override)} if run_vision_override is not None else {}),
    } if parse_result.image_urls else None

    # Permanent failures: empty or oversized content won't become valid
    # on retry. Three outcomes depending on what the parser produced and
    # whether the handler is a structured source that legitimately
    # yields image-first posts:
    if stripped_len < cfg.min_content_chars:
        has_image_urls = bool(parse_result.image_urls)
        if parse_result.allow_image_only and has_image_urls:
            # Structured-source handler (xhs / x syndication API)
            # returned a post whose body is below threshold but has
            # images. Treat as image_only: completed + index skipped,
            # but still run the image download + vision pipeline so
            # figures are stored. Retrieval on these docs will match
            # by title / metadata only; image semantics are not fed
            # into the embedding index in Phase 1 (see Phase 3).
            logger.info(
                "parse_document: image_only doc=%s (body %d < %d, images=%d)",
                doc_id, stripped_len, cfg.min_content_chars,
                len(parse_result.image_urls or []),
            )
            DOCUMENT_OUTCOMES.labels(outcome="image_only").inc()
            # error_type here is a terminal-outcome label (matches
            # DOCUMENT_OUTCOMES labels), not an error; status stays completed.
            image_only_fields: dict = dict(
                title=parse_result.title or source_title,
                content=content,
                status="completed",
                index_status="skipped",
                parse_engine=used_engine,
                error_type="image_only",
                error_msg="",
                error_trace=None,
                error_code=None,
                image_status="pending",
            )
            if parse_result.page_count is not None:
                image_only_fields["page_count"] = parse_result.page_count
            await update_doc(doc_id, **image_only_fields)
            from worker.queue import enqueue
            await enqueue("download_and_store_images", download_payload)
            return

        doc_pages = getattr(doc, "page_count", None)
        parsed_pages = getattr(parse_result, "page_count", None)
        known_pages = doc_pages if isinstance(doc_pages, int) else (parsed_pages if isinstance(parsed_pages, int) else 0)
        is_scanned_pdf = (
            bool(storage_key)
            and (filename or source or "").lower().endswith(".pdf")
            and used_engine in ("pdfium", "markitdown")
            and known_pages > 0
        )
        if is_scanned_pdf:
            logger.warning(
                "parse_document: scanned PDF without text layer doc=%s (engine=%s)",
                doc_id, used_engine,
            )
            PARSE_EMPTY_TOTAL.labels(engine=used_engine).inc()
            DOCUMENT_OUTCOMES.labels(outcome="scanned_needs_ocr").inc()
            await update_doc(
                doc_id, status="failed",
                index_status="skipped",
                parse_engine=used_engine,
                error_msg="PDF has pages but no extractable text layer (scanned document requires OCR)",
                error_type="scanned_needs_ocr",
                error_code=ErrorCode.SCANNED_NEEDS_OCR,
            )
            return

        logger.warning(
            "parse_document: empty content for doc %s (len=%d < %d)",
            doc_id, stripped_len, cfg.min_content_chars,
        )
        PARSE_EMPTY_TOTAL.labels(engine=used_engine).inc()
        DOCUMENT_OUTCOMES.labels(outcome="empty_content").inc()
        await update_doc(
            doc_id, status="failed",
            index_status="skipped",
            error_msg="Parsing returned empty or below-threshold content",
            error_type="empty_content",
            error_code=ErrorCode.EMPTY_CONTENT,
        )
        return

    if len(content) > cfg.max_content_chars:
        logger.warning(
            "parse_document: content too large (%d > %d) doc=%s",
            len(content), cfg.max_content_chars, doc_id,
        )
        DOCUMENT_OUTCOMES.labels(outcome="too_large").inc()
        await update_doc(
            doc_id, status="failed",
            index_status="skipped",
            error_msg=(
                f"Parsed content exceeds {cfg.max_content_chars} characters"
            ),
            error_type="too_large",
            error_code=ErrorCode.CONTENT_TOO_LARGE,
        )
        return

    has_image_urls = bool(parse_result.image_urls)
    has_inline_images = bool(parse_result.image_refs)
    vision_configured = bool(cfg.vision_base_url)
    if run_vision_override is not None:
        run_vision = vision_configured and bool(run_vision_override)
    else:
        run_vision = vision_configured and processing_profile != "fast"

    # In "fast" profile, parse + image storage finish quickly and skip
    # background embedding/vision until the caller opts in via /enrich.
    if run_index_override is not None:
        do_index = cfg.enable_indexing and bool(run_index_override)
    else:
        do_index = cfg.enable_indexing and processing_profile != "fast"

    # Extract inline image metadata and rewrite raw image references to
    # canonical ``image://{index}`` anchors before saving ``content`` so
    # downstream sections & LLM prompts share deterministic image positions.
    enriched_inline_refs = None
    if not has_image_urls and has_inline_images:
        raw_ref_names = {r.name for r in parse_result.image_refs}
        enriched_inline_refs = extract_metadata_into_refs(content, parse_result.image_refs)
        surviving_names = {r.name for r in enriched_inline_refs}
        dropped_names = raw_ref_names - surviving_names
        if enriched_inline_refs:
            content = rewrite_image_anchors(
                content, enriched_inline_refs, dropped_names=dropped_names,
            )
        else:
            # Every inline image was filtered out (< MIN_DIMENSION)
            content = rewrite_image_anchors(content, [], dropped_names=dropped_names)
            has_inline_images = False
            enriched_inline_refs = None

    # Persist inline images to S3 + DB *before* flipping status to completed so
    # polling clients never observe status="completed" with canonical image://
    # anchors in content while document_images is still empty.
    if enriched_inline_refs is not None:
        from api.image_stream import stream_upload_and_store_refs
        uploaded_count = await stream_upload_and_store_refs(
            enriched_inline_refs, kb_id=kb_id, doc_id=doc_id,
            vision_configured=run_vision,
        )
        if uploaded_count > 0:
            image_status = "completed"
        else:
            image_status = "none"
            has_inline_images = False
    elif has_image_urls:
        image_status = "pending"
    else:
        image_status = "none"

    # ``page_count`` set conditionally: don't clobber an upload-time
    # value (PDF/PPTX gates) with None when the parser didn't produce
    # one (PDF parsers don't currently emit it).
    update_fields: dict = dict(
        title=parse_result.title or filename or source_title,
        content=content,
        status="indexing" if do_index else "completed",
        index_status="pending" if do_index else "skipped",
        parse_engine=used_engine,
        image_status=image_status,
        error_msg="", error_type=None, error_trace=None, error_code=None,
    )
    if parse_result.page_count is not None:
        update_fields["page_count"] = parse_result.page_count
    await update_doc(doc_id, **update_fields)

    # Follow-up tasks. Do this last so a crash mid-handler doesn't leave
    # the queue with duplicate index_document tasks competing.
    from worker.queue import enqueue
    if do_index:
        await enqueue("index_document", {"doc_id": doc_id, "kb_id": kb_id})
    else:
        # Disabled / fast path: parse completion is the doc's terminal
        # usable state, so count it here (index_document never runs).
        DOCUMENT_OUTCOMES.labels(outcome="completed").inc()

    if has_image_urls:
        await enqueue("download_and_store_images", download_payload)
    elif has_inline_images and run_vision:
        vision_payload = {"kb_id": kb_id, "doc_id": doc_id}
        if language:
            vision_payload["language"] = language
        if vision_detail:
            vision_payload["detail"] = vision_detail
        await enqueue("analyze_images", vision_payload)


# ---------------------------------------------------------------------------
# index_document
# ---------------------------------------------------------------------------

@_register("index_document")
async def handle_index_document(payload: dict) -> None:
    doc_id = payload["doc_id"]
    kb_id = payload["kb_id"]
    try:
        doc = await load_doc(doc_id)
    except ValueError:
        # Doc was deleted between enqueue and dequeue. Idempotent skip,
        # mirroring handle_parse_document's missing-doc branch.
        logger.info("index_document: doc %s missing, skipping", doc_id)
        return
    if payload.get("use_edited"):
        from api.routes.edited import resolve_document_text
        content, _src = await resolve_document_text(doc, prefer_edited=True)
    else:
        content = doc.content

    cfg = get_settings()
    splitter = Splitter(
        chunk_size=cfg.splitter_chunk_size,
        chunk_overlap=cfg.splitter_chunk_overlap,
    )
    chunks = splitter.split(content)

    embedder = get_embedder()
    texts = [c.content for c in chunks]
    try:
        embeddings = await embedder.embed_batch(texts) if texts else []
        chunk_data = [
            ChunkData(
                id=c.id, doc_id=doc_id, kb_id=kb_id,
                content=c.content, embedding=embeddings[i],
                chunk_index=c.index, parent_id=None,
            )
            for i, c in enumerate(chunks)
        ]
        async with await PgVectorStore.create() as store:
            if hasattr(store, "replace_doc_text_chunks"):
                await store.replace_doc_text_chunks(doc_id, chunk_data)
            else:
                await store.upsert(chunk_data)
    except Exception as e:
        logger.exception("index_document: indexing failed doc=%s", doc_id)
        DOCUMENT_OUTCOMES.labels(outcome="indexing_error").inc()
        # Best-effort indexing: a parse-successful doc stays usable. Mark
        # only the index dimension failed; leave status="completed" and do
        # NOT touch error_* (those describe parse failures — the index
        # error detail lives in the tasks table). Re-raise for queue retry;
        # a later successful retry flips index_status back to completed.
        await update_doc(
            doc_id, status="completed", index_status="failed",
        )
        raise  # re-raise for queue retry/backoff

    DOCUMENT_OUTCOMES.labels(outcome="completed").inc()
    await update_doc(
        doc_id, chunk_count=len(chunk_data),
        status="completed", index_status="completed",
        error_msg="", error_type=None, error_trace=None, error_code=None,
    )
    # If vision descriptions already completed before indexing finished,
    # upsert multimodal image-semantic chunks alongside text chunks.
    await _index_document_images(doc_id, kb_id)


async def _index_document_images(doc_id: str, kb_id: str) -> int:
    """Best-effort multimodal indexing of non-decorative image descriptions.

    Stores each usable image's semantic description + verbatim text as a chunk
    in ``chunks`` with deterministic id ``{doc_id}:img:{image_index}`` and
    ``parent_id = "image://{image_index}"`` so hybrid search and ``/context``
    can retrieve data that only appears inside charts/diagrams/tables.

    No-op when global indexing is disabled or the parent document has not been
    indexed (e.g. ``profile=fast`` / ``metadata_only``).
    """
    cfg = get_settings()
    if not cfg.enable_indexing:
        return 0

    from api.image_utils import is_decorative_image

    try:
        async with get_session() as session:
            doc_row = (await session.execute(
                select(Document.index_status).where(Document.id == doc_id)
            )).first()
            if not doc_row or doc_row[0] != "completed":
                return 0
            imgs = list((await session.execute(
                select(DocumentImage)
                .where(
                    DocumentImage.doc_id == doc_id,
                    DocumentImage.vision_status == "completed",
                )
                .order_by(DocumentImage.image_index)
            )).scalars().all())

        chunk_specs: list[tuple[int, str]] = []
        for img in imgs:
            cat = getattr(img, "category", "") or ""
            if is_decorative_image(category=cat, width=img.width, height=img.height):
                continue
            desc = (img.description or "").strip()
            verb = (getattr(img, "verbatim_text", "") or "").strip()
            if not desc and not verb:
                continue
            header = f"[Image {img.image_index}" + (f" | {cat}" if cat else "") + "]"
            if img.section_title:
                header += f" {img.section_title}"
            parts = [header]
            if desc:
                parts.append(desc)
            if verb:
                parts.append(f"Text in image: {verb}")
            chunk_specs.append((img.image_index, "\n".join(parts)))

        async with await PgVectorStore.create() as store:
            if hasattr(store, "delete_image_chunks"):
                await store.delete_image_chunks(doc_id)
            if not chunk_specs:
                return 0
            embedder = get_embedder()
            texts = [t for _, t in chunk_specs]
            embeddings = await embedder.embed_batch(texts)
            chunk_data = [
                ChunkData(
                    id=f"{doc_id}:img:{idx}",
                    doc_id=doc_id,
                    kb_id=kb_id,
                    content=text,
                    embedding=embeddings[i],
                    chunk_index=100_000 + idx,
                    parent_id=f"image://{idx}",
                )
                for i, (idx, text) in enumerate(chunk_specs)
            ]
            await store.upsert(chunk_data)
            return len(chunk_data)
    except Exception:
        logger.warning(
            "_index_document_images: best-effort image indexing failed for doc=%s",
            doc_id, exc_info=True,
        )
        return 0


# ---------------------------------------------------------------------------
# analyze_images
# ---------------------------------------------------------------------------

@_register("analyze_images")
async def handle_analyze_images(payload: dict) -> None:
    kb_id = payload["kb_id"]
    doc_id = payload["doc_id"]
    detail = payload.get("detail") or "standard"
    force = bool(payload.get("force", False))
    skip_cache = bool(payload.get("skip_cache", False) or force)
    language = payload.get("language")

    from vision.client import VisionClient
    from vision.language import resolve_language
    from storage import get_storage

    client = VisionClient.from_settings()
    if not client.is_configured:
        return

    obj_storage = await get_storage()

    async with get_session() as session:
        if not language:
            doc_row = (await session.execute(
                select(Document.language).where(Document.id == doc_id)
            )).first()
            if doc_row is not None:
                language = doc_row[0]

        stmt = select(DocumentImage).where(DocumentImage.doc_id == doc_id)
        if not force:
            stmt = stmt.where(DocumentImage.vision_status == "pending")
        result = await session.execute(stmt.order_by(DocumentImage.image_index))
        pending = list(result.scalars().all())

    if not pending:
        return

    target_lang = resolve_language(language)

    # Tenant-scoped pHash vision cache: reuse prior completed same-language
    # descriptions only within the configured tenant boundary ("kb" default,
    # "owner" for same-owner KBs, or "document" to disable DB lookup). Never
    # crosses user boundaries because vision descriptions incorporate
    # surrounding document context.
    cache_scope = get_settings().vision_phash_cache_scope
    cached_by_phash: dict[str, tuple[str, str, str]] = {}
    if detail == "standard" and not skip_cache and cache_scope != "document":
        phashes = sorted({img.phash for img in pending if img.phash})
        if phashes:
            async with get_session() as session:
                cache_stmt = select(
                    DocumentImage.phash,
                    DocumentImage.description,
                    DocumentImage.category,
                    DocumentImage.verbatim_text,
                ).where(
                    DocumentImage.phash.in_(phashes),
                    DocumentImage.vision_status == "completed",
                    DocumentImage.description != "",
                    DocumentImage.vision_language == target_lang,
                )
                if cache_scope == "owner":
                    owner_row = (await session.execute(
                        select(KnowledgeBase.owner_uid).where(KnowledgeBase.id == kb_id)
                    )).first()
                    owner_uid = owner_row[0] if owner_row else None
                    if owner_uid:
                        cache_stmt = cache_stmt.join(
                            KnowledgeBase, DocumentImage.kb_id == KnowledgeBase.id
                        ).where(KnowledgeBase.owner_uid == owner_uid)
                    else:
                        cache_stmt = cache_stmt.where(DocumentImage.kb_id == kb_id)
                else:
                    cache_stmt = cache_stmt.where(DocumentImage.kb_id == kb_id)
                cache_rows = (await session.execute(cache_stmt)).all()
            for ph, desc, cat, verb in cache_rows:
                if ph and ph not in cached_by_phash:
                    cached_by_phash[ph] = (desc or "", cat or "", verb or "")

    # Persist cache hits immediately without touching S3 or Vision LLM.
    uncached: list[DocumentImage] = []
    if cached_by_phash:
        hit_updates: list[tuple[str, str, str, str]] = []
        for img in pending:
            hit = cached_by_phash.get(img.phash) if img.phash else None
            if hit is not None:
                hit_updates.append((img.id, hit[0], hit[1], hit[2]))
            else:
                uncached.append(img)
        if hit_updates:
            logger.info(
                "analyze_images: doc=%s reused %d/%d vision descriptions via phash cache (%s)",
                doc_id, len(hit_updates), len(pending), target_lang,
            )
            async with get_session() as sess:
                ids = [u[0] for u in hit_updates]
                rows = (await sess.execute(
                    select(DocumentImage).where(DocumentImage.id.in_(ids))
                )).scalars().all()
                by_id = {r.id: r for r in rows}
                for img_id, desc, cat, verb in hit_updates:
                    rec = by_id.get(img_id)
                    if rec is not None:
                        rec.description = desc
                        rec.category = cat
                        rec.verbatim_text = verb
                        rec.vision_language = target_lang
                        rec.vision_status = "completed"
                await sess.commit()
            from infra.events import publish_doc_event
            await publish_doc_event(doc_id, event="vision_progress")
    else:
        uncached = pending

    if not uncached:
        await _index_document_images(doc_id, kb_id)
        return

    # Intra-document phash deduplication: if the same image appears multiple
    # times inside one document (e.g. a slide footer logo), call Vision once
    # for the representative image and copy the result to its siblings.
    groups: list[list[DocumentImage]] = []
    by_phash_group: dict[str, list[DocumentImage]] = {}
    for img in uncached:
        if img.phash and detail == "standard":
            grp = by_phash_group.get(img.phash)
            if grp is not None:
                grp.append(img)
                continue
            grp = [img]
            by_phash_group[img.phash] = grp
            groups.append(grp)
        else:
            groups.append([img])

    sem = asyncio.Semaphore(5)

    async def _describe_group(group: list[DocumentImage]):
        rep = group[0]
        async with sem:
            try:
                img_bytes = await obj_storage.get(rep.storage_key)
                res = await client.describe_structured(
                    img_bytes,
                    context=rep.context,
                    section_title=rep.section_title,
                    alt=rep.alt,
                    language=language,
                    detail=detail,
                )
                if res and res.description:
                    description = res.description
                    category = res.category
                    verbatim_text = res.verbatim_text
                    status = "completed"
                else:
                    description, category, verbatim_text = "", "", ""
                    status = "failed"
            except Exception:
                logger.exception("Vision analysis failed for image %s", rep.id)
                description, category, verbatim_text = "", "", ""
                status = "failed"

            target_ids = [g.id for g in group]
            async with get_session() as sess:
                rows = (await sess.execute(
                    select(DocumentImage).where(DocumentImage.id.in_(target_ids))
                )).scalars().all()
                for record in rows:
                    record.description = description
                    record.category = category
                    record.verbatim_text = verbatim_text
                    record.vision_language = target_lang if status == "completed" else None
                    record.vision_status = status
                await sess.commit()
            from infra.events import publish_doc_event
            await publish_doc_event(doc_id, event="vision_progress")

    await asyncio.gather(*(_describe_group(grp) for grp in groups))
    await _index_document_images(doc_id, kb_id)


# ---------------------------------------------------------------------------
# download_and_store_images
# ---------------------------------------------------------------------------

@_register("download_and_store_images")
async def handle_download_and_store_images(payload: dict) -> None:
    kb_id = payload["kb_id"]
    doc_id = payload["doc_id"]
    source_url = payload["source_url"]
    image_urls = payload["image_urls"]
    processing_profile = payload.get("processing_profile") or "full"
    language = payload.get("language")
    vision_detail = payload.get("vision_detail")
    run_vision_override = payload.get("run_vision")
    try:
        doc = await load_doc(doc_id)
    except ValueError:
        # Doc was deleted between enqueue and dequeue. Idempotent skip,
        # mirroring handle_parse_document's missing-doc branch.
        logger.info("download_and_store_images: doc %s missing, skipping", doc_id)
        return
    if not language:
        language = getattr(doc, "language", None)
    content = doc.content or ""

    from api.image_stream import refs_from_dict, stream_upload_and_store_refs
    from parsers.image_metadata import extract_metadata_into_refs
    from parsers.postprocess import rewrite_image_anchors
    from parsers.url import download_images_for_url

    # ``download_images_for_url`` threads the source URL's handler:
    # platform-specific Referer/UA headers + image URL canonicalisation
    # (WeChat forces wx_fmt=jpeg, future handlers swap size variants).
    images = await download_images_for_url(source_url, image_urls)
    if not images:
        await update_doc(doc_id, image_status="none")
        return

    # Adapt the dict into the shared streaming pipeline. Assigning the
    # returned refs then clearing the dict lets the closures hold the
    # only live references to image bytes — each upload can release its
    # bytes as soon as the put() completes.
    refs = refs_from_dict(images)
    images = None  # drop the dict so closures become sole owners

    raw_ref_names = {r.name for r in refs}
    enriched = extract_metadata_into_refs(content, refs)
    surviving_names = {r.name for r in enriched}
    dropped_names = raw_ref_names - surviving_names

    cfg = get_settings()
    vision_configured = bool(cfg.vision_base_url)
    if run_vision_override is not None:
        run_vision = vision_configured and bool(run_vision_override)
    else:
        run_vision = vision_configured and processing_profile != "fast"

    if not enriched:
        rewritten = rewrite_image_anchors(content, [], dropped_names=dropped_names)
        update_kw: dict = {"image_status": "none"}
        if rewritten != content:
            update_kw["content"] = rewritten
        await update_doc(doc_id, **update_kw)
        return

    uploaded_count = await stream_upload_and_store_refs(
        enriched,
        kb_id=kb_id, doc_id=doc_id,
        vision_configured=run_vision,
    )

    if uploaded_count <= 0:
        await update_doc(doc_id, image_status="none")
        return

    rewritten = rewrite_image_anchors(content, enriched, dropped_names=dropped_names)
    update_kw = {"image_status": "completed"}
    if rewritten != content:
        update_kw["content"] = rewritten
    await update_doc(doc_id, **update_kw)

    if run_vision:
        from worker.queue import enqueue
        vision_payload = {"kb_id": kb_id, "doc_id": doc_id}
        if language:
            vision_payload["language"] = language
        if vision_detail:
            vision_payload["detail"] = vision_detail
        await enqueue("analyze_images", vision_payload)


# ---------------------------------------------------------------------------
# capture_site (website capture -> SiteProfile)
# ---------------------------------------------------------------------------

async def _capture_hydrate_image_ids(doc_id: str) -> dict[str, tuple[str, str]]:
    """filename -> (image_id, storage_key) for a doc's DocumentImage rows."""
    async with get_session() as session:
        rows = (await session.execute(
            select(DocumentImage.filename, DocumentImage.id, DocumentImage.storage_key)
            .where(DocumentImage.doc_id == doc_id))).all()
    return {fn: (iid, skey) for fn, iid, skey in rows}


@_register("capture_site")
async def handle_capture(payload: dict) -> None:
    """Guard wrapper: the capture Document must never stay stuck in
    ``capturing``. Any failure marks it ``failed`` — permanent errors
    (blacklist/404/anti-bot) and SSRF/URL rejections are terminal (no retry,
    no dead-task alert); anything else is re-raised so the queue retries."""
    from api.errors import AppError

    doc_id = payload["doc_id"]
    await update_doc(doc_id, status="capturing")
    try:
        await _capture_core(payload)
    except PermanentParseError as e:
        await update_doc(doc_id, status="failed", error_type="permanent",
                         error_msg=str(e)[:500],
                         error_code=getattr(e, "error_code", ErrorCode.PARSE_UNRESOLVABLE))
    except AppError as e:
        # SSRF / malformed URL — the submitter's problem, not infra. Terminal
        # so we don't burn 3 retries + a dead-task alert on a private-IP URL.
        await update_doc(doc_id, status="failed", error_type="url_fetch_error",
                         error_msg=str(e)[:500],
                         error_code=e.code)
    except Exception as e:
        await update_doc(doc_id, status="failed", error_type="parse_error",
                         error_msg=str(e)[:500], error_trace=traceback.format_exc(),
                         error_code=_parse_error_code(e, is_url=True))
        raise


class _HandlerCaptureDeps:
    """Real CaptureDeps for the worker: opens a stealthed parse_session page,
    uploads ImageRefs to S3 + DB, and hydrates image ids. References the
    worker.handlers module globals (parse_session/get_storage/stream_upload_
    and_store_refs/_capture_hydrate_image_ids) so existing tests' patches bite."""
    # Stealth (T1): realistic desktop Chrome UA + webdriver shim + locale so more
    # sites render real content instead of a bot-challenge. Mirrors the anti-bot
    # path in parsers/url/_generic.py. (T0 plain-HTTP tier + T2 proxy: TODO.)
    _CAPTURE_UA = (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
    _ANTI_WEBDRIVER = ("Object.defineProperty(navigator, 'webdriver', "
                       "{get: () => undefined})")

    def __init__(self, cfg, kb_id: str, doc_id: str, storage):
        self._cfg = cfg
        self._kb_id = kb_id
        self._doc_id = doc_id
        self.storage = storage

    def open_page(self):
        cfg = self._cfg
        session = parse_session(
            block_heavy=False, user_agent=self._CAPTURE_UA, locale="en-US",
            init_script=self._ANTI_WEBDRIVER,
            viewport={"width": cfg.capture_viewport_width,
                      "height": cfg.capture_viewport_height})

        class _PageCM:
            async def __aenter__(_self):
                ctx = await session.__aenter__()
                try:
                    return await ctx.new_page()
                except BaseException:
                    await session.__aexit__(*sys.exc_info())
                    raise

            async def __aexit__(_self, *exc):
                return await session.__aexit__(*exc)

        return _PageCM()

    async def upload_image_refs(self, refs, *, vision_configured):
        return await stream_upload_and_store_refs(
            refs, kb_id=self._kb_id, doc_id=self._doc_id,
            vision_configured=vision_configured)

    async def hydrate_image_ids(self):
        return await _capture_hydrate_image_ids(self._doc_id)


async def _capture_core(payload: dict) -> None:
    """Thin wrapper: SSRF pre-check, run the reusable capture orchestration,
    then persist the profile + enqueue vision backfill."""
    doc_id, kb_id, url = payload["doc_id"], payload["kb_id"], payload["url"]
    cfg = get_settings()
    await reresolve_and_check_ssrf(url)
    storage = await get_storage()
    deps = _HandlerCaptureDeps(cfg, kb_id, doc_id, storage)
    outcome: CaptureOutcome = await run_capture(url, kb_id, doc_id, cfg, deps)

    await update_doc(doc_id, status="completed", index_status="skipped",
                     image_status=("completed" if outcome.has_images else "none"),
                     title=outcome.title, profile=outcome.profile.model_dump(),
                     error_msg="", error_type=None, error_trace=None, error_code=None)
    if outcome.enqueue_image_analysis:
        vision_payload = {"kb_id": kb_id, "doc_id": doc_id}
        if payload.get("language"):
            vision_payload["language"] = payload["language"]
        await enqueue("analyze_images", vision_payload)

