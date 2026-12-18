import asyncio
import base64
import hashlib
import os
import time
import uuid
import logging
from datetime import datetime, timedelta, timezone
from typing import Literal
from fastapi import APIRouter, Depends, UploadFile, File, Query, Request
from sqlalchemy import delete as sa_delete, exists, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import defer, selectinload

from api.schemas import (
    DocumentResponse, DocumentIngestResponse, DocumentDetailResponse,
    DocumentURLRequest, DocumentTextRequest, DocumentSourceURLResponse,
    DocumentListResponse, OutlineItem,
    CreateUploadRequest, CreateUploadResponse,
    VisionProgress, DocumentProfileResponse,
    DocumentSectionItem, DocumentStructureResponse,
    DocumentContextRequest, DocumentContextResponse,
    DocumentEnrichRequest, DocumentEnrichResponse,
)
from api.errors import AppError, ErrorCode, error_fields
from api.rate_limit import RATE_LIMITED_RESPONSE, rate_limit
from api.url_validation import validate_url
from api.doc_title import title_from_url
from db.base import get_session
from db.models import Document, DocumentImage, KnowledgeBase, Task
from parsers.registry import registry
from parsers.outline import extract_outline
from storage import get_storage
from vectorstore.pgvector import PgVectorStore
from config import get_settings

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/knowledgebases")


# Shared bucket across all three ingest verbs (file/url/text): from the
# caller's perspective they're the same logical "ingest one document"
# operation, just over different transport. Sharing the bucket prevents
# a client from getting 3× the throughput by round-robining endpoints.
_ingest_limiter = Depends(rate_limit(
    "doc_ingest",
    rate=lambda: get_settings().ratelimit_doc_ingest_per_min,
    per_seconds=60,
))


def _edit_fields(doc: Document) -> dict:
    """The three public edited-content fields, for spreading into a response.

    Only the read paths (list / detail) use this. The ingest-time builders
    deliberately keep the schema defaults: a document being created cannot
    already carry an edit, and a dedup hit's edit state is not part of what
    that response promises (same reasoning as its empty ``content``).
    """
    return {
        "has_edit": bool(doc.edited_storage_key),
        "edited_revision": doc.edited_revision or 0,
        "edited_at": doc.edited_at.isoformat() if doc.edited_at else None,
    }


def _doc_to_response(doc: Document) -> DocumentResponse:
    return DocumentResponse(
        id=doc.id, kb_id=doc.kb_id, title=doc.title, source=doc.source,
        chunk_count=doc.chunk_count,
        status=doc.status, index_status=doc.index_status, error_msg=doc.error_msg,
        created_at=doc.created_at.isoformat(),
        **error_fields(doc.error_code),
        **_edit_fields(doc),
    )


def _dedup_response(doc: Document) -> DocumentIngestResponse:
    """Build an ingest response from an existing document (dedup hit).

    ``content`` is deliberately empty: returning the existing doc's
    parsed text to a caller that happened to upload a file with the
    same hash would leak content across the (hash, kb) boundary —
    relevant now that we're on sha256 (W5-4) but was a real concern
    under MD5 collisions. Clients that need the full content can GET
    /documents/{id} with their normal auth.
    """
    return DocumentIngestResponse(
        id=doc.id, kb_id=doc.kb_id, title=doc.title,
        source=doc.source, chunk_count=doc.chunk_count,
        status=doc.status, index_status=doc.index_status, error_msg=doc.error_msg or "",
        created_at=doc.created_at.isoformat(),
        content="",
        outline=[],
        image_status=doc.image_status,
        **error_fields(doc.error_code),
    )


# Statuses at which the parse stage is finished (or permanently failed).
# ``indexing`` means parse has handed off to embedding — content is in
# the DB, so ``?wait=true`` callers have the result they asked for.
_PARSE_TERMINAL_STATUSES = {"indexing", "completed", "failed"}


async def _wait_for_parse(doc_id: str) -> None:
    """Poll the Document row until parse has finished or timeout hits.

    Used by ``?wait=true`` to give sync-style callers the same shape
    they used to get before API slimming. If the timeout elapses we
    return silently — the caller sees whatever state the doc is in
    (typically ``queued``/``parsing``) and can fetch later via GET.
    """
    cfg = get_settings()
    deadline = time.monotonic() + cfg.ingest_wait_timeout_seconds
    poll = cfg.ingest_wait_poll_interval_seconds
    while time.monotonic() < deadline:
        async with get_session() as session:
            doc = await session.get(Document, doc_id)
            if doc is None or doc.status in _PARSE_TERMINAL_STATUSES:
                return
        await asyncio.sleep(poll)


def _queued_response(doc: Document) -> DocumentIngestResponse:
    """Response for the fast path where we just created the doc.

    Avoids a second round-trip to re-read what we already know — keeps
    the API response under ~10 ms in the ``wait=false`` default mode.
    """
    # Freshly enqueued: error_code is always None here, so no error_fields()
    # spread (unlike the persisted-doc builders). If early errors ever get
    # surfaced pre-parse, add **error_fields(doc.error_code) here too.
    return DocumentIngestResponse(
        id=doc.id, kb_id=doc.kb_id, title=doc.title, source=doc.source,
        chunk_count=doc.chunk_count, status=doc.status,
        index_status=doc.index_status, error_msg=doc.error_msg or "",
        created_at=doc.created_at.isoformat(),
        content="", outline=[],
        image_status=doc.image_status,
    )


async def _fresh_ingest_response(doc_id: str) -> DocumentIngestResponse:
    """Re-read the Document after ``?wait=true`` so the response
    reflects whatever state parse reached. Used only on the slow path —
    the fast path uses ``_queued_response`` on the in-memory row we
    just inserted.
    """
    async with get_session() as session:
        doc = await session.get(Document, doc_id)
    if doc is None:
        # Racy delete between enqueue and wait completion — rare but
        # valid; surface as 404 rather than pretending success.
        raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")

    outline = extract_outline(doc.content) if doc.content else []
    return DocumentIngestResponse(
        id=doc.id, kb_id=doc.kb_id, title=doc.title, source=doc.source,
        chunk_count=doc.chunk_count, status=doc.status,
        index_status=doc.index_status, error_msg=doc.error_msg or "",
        created_at=doc.created_at.isoformat(),
        content=doc.content or "",
        outline=[OutlineItem(**item) for item in outline],
        image_status=doc.image_status,
        **error_fields(doc.error_code),
    )


def _extract_request_language(
    request: Request | None, explicit: str | None = None,
) -> str | None:
    """Resolve optional per-request locale: explicit param > X-Language > Accept-Language."""
    from vision.language import parse_locale

    if explicit:
        parsed = parse_locale(explicit)
        if parsed:
            return parsed
    if request is None:
        return None
    return (
        parse_locale(request.headers.get("X-Language"))
        or parse_locale(request.headers.get("Accept-Language"))
    )


def _safe_str(obj: object, attr: str, default: str = "") -> str:
    val = getattr(obj, attr, default)
    return val if isinstance(val, str) else default


def _safe_opt_str(obj: object, attr: str) -> str | None:
    val = getattr(obj, attr, None)
    return val if isinstance(val, str) else None


def _safe_int(obj: object, attr: str) -> int | None:
    val = getattr(obj, attr, None)
    return val if isinstance(val, int) and not isinstance(val, bool) else None


def _image_dicts_from_rows(rows) -> list[dict]:
    out: list[dict] = []
    for img in rows:
        out.append({
            "index": _safe_int(img, "image_index"),
            "width": _safe_int(img, "width"),
            "height": _safe_int(img, "height"),
            "category": _safe_str(img, "category", ""),
            "vision_status": _safe_str(img, "vision_status", "pending"),
            "section_title": _safe_str(img, "section_title", ""),
            "context": _safe_str(img, "context", ""),
            "page": _safe_int(img, "page"),
        })
    return out


async def _enqueue_ingest(
    kb_id: str, *,
    source: str, storage_key: str | None,
    filename: str, selected_engine: str,
    file_hash: str | None,
    file_hash_sha256: str | None = None,
    doc_id: str | None = None,
    wait: bool = False,
    page_count: int | None = None,
    title: str | None = None,
    processing_profile: str = "full",
    language: str | None = None,
) -> DocumentIngestResponse:
    """Create a Document row and enqueue parse work (unless ``metadata_only``).

    Returns immediately unless ``wait=True``, in which case polls the DB
    for up to ``ingest_wait_timeout_seconds`` so callers still get the
    parsed content inline. The wait window intentionally covers *parse*
    only (``status in indexing|completed|failed``) — embedding and image
    analysis keep running in the background regardless.

    ``processing_profile`` controls how much background work runs:
      * ``full`` (default): parse + images + vision + embedding
      * ``fast``: parse + clean + images (skip vision & embedding until /enrich)
      * ``metadata_only``: store raw file & upload metadata only (instant
        ``completed``, zero parser/vision/embedding cost; upgradeable via /enrich)

    ``title`` overrides the ``filename or source`` placeholder for
    callers whose source isn't presentable as-is (URL ingest).
    """
    doc_id = doc_id or str(uuid.uuid4())
    is_meta_only = processing_profile == "metadata_only"

    from worker.queue import enqueue_in_session
    async with get_session() as session:
        # Fields explicitly seeded instead of relying on SA defaults so
        # the in-memory instance is immediately consistent — the fast
        # path returns ``doc`` without a re-read, and server_default
        # values only materialise on refresh from a real DB.
        doc = Document(
            id=doc_id, kb_id=kb_id,
            title=title or filename or source,
            source=source, parse_engine=selected_engine,
            status="completed" if is_meta_only else "queued",
            storage_key=storage_key,
            file_hash=file_hash,
            file_hash_sha256=file_hash_sha256,
            content="",
            image_status="none" if is_meta_only else "pending",
            index_status="skipped" if is_meta_only else "pending",
            chunk_count=0, error_msg="",
            page_count=page_count,
            language=language,
            processing_profile=processing_profile,
        )
        session.add(doc)
        if not is_meta_only:
            # Atomic with the Document: a DB blip between two separate
            # commits would otherwise orphan a queued doc with no worker
            # task, and ``_find_existing_by_hash`` would then dedup against
            # that wedged row on every retry.
            task_payload: dict = {
                "doc_id": doc_id, "kb_id": kb_id,
                "storage_key": storage_key, "source": source,
                "filename": filename, "selected_engine": selected_engine,
            }
            if processing_profile != "full":
                task_payload["processing_profile"] = processing_profile
            if language:
                task_payload["language"] = language
            enqueue_in_session(session, "parse_document", task_payload)
        await session.commit()
        await session.refresh(doc)

    if is_meta_only or not wait:
        return _queued_response(doc)

    await _wait_for_parse(doc_id)
    return await _fresh_ingest_response(doc_id)


async def _validate_kb(kb_id: str):
    async with get_session() as session:
        kb_result = await session.execute(select(KnowledgeBase).where(KnowledgeBase.id == kb_id))
        if not kb_result.scalar_one_or_none():
            raise AppError(404, ErrorCode.NOT_FOUND, "KnowledgeBase not found")


def _claimed_ext_label(filename: str) -> str:
    """Bucket a filename's extension into the bounded EXT_FAMILIES key
    set so it's safe to use as a Prometheus label without inviting
    cardinality blowups from arbitrary attacker-supplied extensions.
    """
    from api.mime_sniff import EXT_FAMILIES
    _, ext = os.path.splitext(filename.lower())
    return ext if ext in EXT_FAMILIES else "other"


def _upload_not_found() -> AppError:
    """Fresh 404 per raise-site: re-raising one shared AppError instance
    would accumulate stale traceback frames across the different reject
    paths and mislead error aggregation."""
    return AppError(
        404, ErrorCode.UPLOAD_NOT_FOUND,
        "Upload not found — never uploaded, failed, or expired",
    )


def _encode_upload_id(storage_key: str) -> str:
    """base64url the staging key so it survives as one URL path segment
    in /uploads/{upload_id}/complete. Not a seal or secret — see spec."""
    return base64.urlsafe_b64encode(storage_key.encode()).decode().rstrip("=")


def _decode_upload_id(upload_id: str) -> str:
    """Inverse of _encode_upload_id. Raises on malformed input."""
    pad = "=" * (-len(upload_id) % 4)
    return base64.urlsafe_b64decode(upload_id + pad).decode()


# Canonical storage-key builders. Kept in one place so the format the
# presigned path *writes* (create_upload) and the format complete_upload
# *parses* for tenant isolation cannot silently drift apart.
def _staging_prefix(kb_id: str) -> str:
    return f"upload_staging/{kb_id}/"


def _staging_key(kb_id: str, doc_id: str, filename: str) -> str:
    return f"{_staging_prefix(kb_id)}{doc_id}/{filename}"


def _final_key(kb_id: str, doc_id: str, filename: str) -> str:
    return f"upload_files/{kb_id}/{doc_id}/{filename}"


def _record_upload_reject(
    *, kb_id: str, filename: str, size: int, reason: str, **extra: object,
) -> None:
    """Single source of truth for upload-time 4xx rejections.

    Emits a WARN log with the unbounded specifics (kb / filename /
    size / detected family / limit) so operators can grep
    ``upload_rejected`` to recover the exact file behind a 4xx — the
    HTTP access log only has status code, not filename. Bumps the
    bounded ``UPLOAD_REJECTED_TOTAL`` counter so alert rules can fire
    on sustained rejection rate.
    """
    from infra.metrics import UPLOAD_REJECTED_TOTAL
    extra_str = " ".join(f"{k}={v}" for k, v in extra.items())
    logger.warning(
        "upload_rejected kb=%s filename=%s size=%d reason=%s %s",
        kb_id, filename, size, reason, extra_str,
    )
    UPLOAD_REJECTED_TOTAL.labels(
        reason=reason,
        claimed_ext=_claimed_ext_label(filename),
    ).inc()


def _run_upload_gates(kb_id: str, filename: str, raw: bytes) -> int | None:
    """Shared upload validation for both the multipart `/file` path and the
    presigned `complete` path. Raises the same AppError on rejection and
    returns page_count (or None). Does NOT do dedup — callers own that.

    content_type is intentionally not a parameter: none of these gates read
    it; it is only a storage-put argument, which each caller supplies.
    """
    cfg = get_settings()

    # Size gate #0: a 0-byte body means the file never reached us intact.
    # Diagnosed in prod (2026-07): the vast majority of ``empty_content``
    # failures were files whose stored sha256 == sha256(b"") — i.e. the
    # body was already empty at this ``read()``, before any storage write
    # or parse. So the content isn't lost in our pipeline; it arrives
    # empty (user picked an empty file, or — more often — the body was
    # truncated upstream, e.g. reverse-proxy body buffering onto a full
    # disk). Reject here with a distinct code + reason so these stop
    # flowing into storage → parse → the bad-case digest, and so the
    # reject counter gives ops a clean signal to correlate against the
    # ingress/proxy logs instead of drowning in empty_content noise.
    if len(raw) == 0:
        _record_upload_reject(
            kb_id=kb_id, filename=filename, size=0, reason="empty_upload",
        )
        raise AppError(
            400, ErrorCode.EMPTY_UPLOAD,
            "Uploaded file is empty (0 bytes) — the body may have been "
            "truncated in transit; please re-upload the file",
        )

    # Size gate #2: some clients / transports don't set Content-Length reliably,
    # so re-check after the read in case file.size was None.
    if len(raw) > cfg.max_upload_bytes:
        _record_upload_reject(
            kb_id=kb_id, filename=filename, size=len(raw),
            reason="too_large", limit=cfg.max_upload_bytes,
        )
        raise AppError(
            413, ErrorCode.UPLOAD_TOO_LARGE,
            f"File exceeds {cfg.max_upload_bytes} bytes",
            error_data={"current": len(raw), "limit": cfg.max_upload_bytes},
        )

    # MIME sniff gate: reject cross-family magic/extension mismatch when
    # STRICT_MIME_CHECK=True. In non-strict mode we still bump the counter
    # so operators can observe mismatches before flipping the flag on.
    from api.mime_sniff import check_mime
    from infra.metrics import UPLOAD_MIME_MISMATCH_TOTAL
    ok, detected = check_mime(filename, raw[:2048])
    if not ok:
        UPLOAD_MIME_MISMATCH_TOTAL.labels(
            claimed_ext=_claimed_ext_label(filename),
            detected=detected or "(none)",
        ).inc()
        if cfg.strict_mime_check:
            _record_upload_reject(
                kb_id=kb_id, filename=filename, size=len(raw),
                reason="mime_mismatch", detected=detected or "(none)",
            )
            _, claimed_ext = os.path.splitext(filename.lower())
            raise AppError(
                400, ErrorCode.MIME_MISMATCH,
                f"File content doesn't match extension {claimed_ext!r} "
                f"(detected family: {detected})",
            )
        logger.warning(
            "mime_mismatch (non-strict, allowed): filename=%s detected=%s",
            filename, detected,
        )

    # Page-count gate. The byte cap above does not catch the
    # "small file, many pages" shape — a 19 MB scanned PDF can hide
    # 1000+ pages mineru cannot OCR within its 120 s timeout, and a
    # text-only PPTX with 1000 slides multiplies parse + vision cost
    # across each slide while staying tiny on disk. Counting is cheap
    # for both formats (xref-table read for PDF, zip dir listing for
    # PPTX) so we pay ~ms to save the S3 write, worker slot, and
    # downstream parser call we'd otherwise burn.
    # ``page_count`` falls out of the gate for free — persist it so the
    # detail API can surface it without re-inspecting the bytes.
    page_count: int | None = None
    _, ext = os.path.splitext(filename.lower())
    if ext == ".pdf":
        from api.pdf_inspect import count_pdf_pages, is_pdf_encrypted
        pages = count_pdf_pages(raw)
        if pages is None and is_pdf_encrypted(raw):
            _record_upload_reject(
                kb_id=kb_id, filename=filename, size=len(raw),
                reason="encrypted",
            )
            raise AppError(
                400, ErrorCode.FILE_ENCRYPTED,
                "PDF is password-protected; please remove the password and re-upload",
            )
        if pages is not None and pages > cfg.max_pdf_pages:
            _record_upload_reject(
                kb_id=kb_id, filename=filename, size=len(raw),
                reason="too_many_pages", pages=pages, limit=cfg.max_pdf_pages,
            )
            raise AppError(
                413, ErrorCode.PDF_TOO_MANY_PAGES,
                f"PDF has {pages} pages; max allowed is {cfg.max_pdf_pages}",
                error_data={"current": pages, "limit": cfg.max_pdf_pages},
            )
        page_count = pages
    elif ext == ".pptx":
        from api.pptx_inspect import count_pptx_slides
        slides = count_pptx_slides(raw)
        if slides is not None and slides > cfg.max_pptx_slides:
            _record_upload_reject(
                kb_id=kb_id, filename=filename, size=len(raw),
                reason="too_many_slides", slides=slides,
                limit=cfg.max_pptx_slides,
            )
            raise AppError(
                413, ErrorCode.PPTX_TOO_MANY_SLIDES,
                f"PPTX has {slides} slides; max allowed is {cfg.max_pptx_slides}",
                error_data={"current": slides, "limit": cfg.max_pptx_slides},
            )
        page_count = slides

    return page_count


@router.post(
    "/{kb_id}/documents/file",
    response_model=DocumentIngestResponse,
    status_code=201,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[_ingest_limiter],
)
async def ingest_file(
    kb_id: str,
    request: Request,
    file: UploadFile = File(...),
    wait: bool = Query(
        False,
        description=(
            "When true, block until the parse stage is done (or timeout) "
            "and return the content in the response. Default false → "
            "immediate queued response; poll GET /documents/{id} for progress."
        ),
    ),
    profile: Literal["full", "fast", "metadata_only"] = Query(
        "full",
        description=(
            "Processing profile: 'full' (default: parse + images + vision + index), "
            "'fast' (parse + images only; skip vision/index until /enrich), "
            "'metadata_only' (store file + upload metadata only; instant completed)."
        ),
    ),
    language: str | None = Query(
        None,
        description="Optional BCP-47 locale for vision output (falls back to X-Language / Accept-Language).",
    ),
):
    await _validate_kb(kb_id)

    cfg = get_settings()

    # Size gate #1: use Starlette's reported size if present. Cheapest rejection
    # path — fail before we even call .read() on multipart body.
    if file.size is not None and file.size > cfg.max_upload_bytes:
        _record_upload_reject(
            kb_id=kb_id, filename=file.filename or "upload",
            size=file.size, reason="too_large", limit=cfg.max_upload_bytes,
        )
        raise AppError(
            413, ErrorCode.UPLOAD_TOO_LARGE,
            f"File exceeds {cfg.max_upload_bytes} bytes",
            error_data={"current": file.size, "limit": cfg.max_upload_bytes},
        )

    filename = file.filename or "upload"
    selected_engine = registry.auto_select(filename=filename)
    raw = await file.read()

    page_count = _run_upload_gates(kb_id, filename, raw)

    # Per-KB file-hash dedup. Idempotency for accidental retries and
    # double-uploads that previously re-ran parse + embed and OOM'd the host.
    #
    # sha256 is the primary key for W5-4+; MD5 is still computed so
    # we can match pre-migration rows whose only hash is legacy MD5.
    # New writes leave MD5 NULL — no new MD5 rows get created.
    file_hash_sha256 = hashlib.sha256(raw).hexdigest()
    legacy_md5 = hashlib.md5(raw).hexdigest()
    existing = await _find_existing_by_hash(
        kb_id, sha256=file_hash_sha256, md5=legacy_md5,
    )
    if existing is not None:
        logger.info(
            "Dedup hit: kb=%s sha256=%s existing_doc=%s status=%s",
            kb_id, file_hash_sha256, existing.id, existing.status,
        )
        return _dedup_response(existing)

    doc_id = str(uuid.uuid4())
    obj_storage = await get_storage()
    storage_key = _final_key(kb_id, doc_id, filename)
    await obj_storage.put(storage_key, raw, content_type=file.content_type or "")

    # Drop the upload buffer before enqueue so concurrent requests don't
    # stack 50 MB each while waiting on the DB round-trip.
    raw = None  # noqa: F841

    return await _enqueue_ingest(
        kb_id,
        source=filename, storage_key=storage_key,
        filename=filename, selected_engine=selected_engine,
        file_hash=None, file_hash_sha256=file_hash_sha256,
        doc_id=doc_id, wait=wait,
        page_count=page_count,
        processing_profile=profile,
        language=_extract_request_language(request, language),
    )


@router.post(
    "/{kb_id}/documents/uploads",
    response_model=CreateUploadResponse,
    status_code=201,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[_ingest_limiter],
)
async def create_upload(kb_id: str, body: CreateUploadRequest):
    """Mint a presigned PUT URL for a direct client->storage upload.

    POST (not GET): minting a short-lived write credential is neither safe
    nor idempotent, carries a body, and must not be cached.
    """
    await _validate_kb(kb_id)
    cfg = get_settings()
    filename = body.filename

    # Advisory early-reject: declared size over the cap. The binding size
    # gate is HEAD at `complete` — a client can still lie here.
    if body.size is not None and body.size > cfg.max_upload_bytes:
        _record_upload_reject(
            kb_id=kb_id, filename=filename, size=body.size,
            reason="too_large", limit=cfg.max_upload_bytes,
        )
        raise AppError(
            413, ErrorCode.UPLOAD_TOO_LARGE,
            f"File exceeds {cfg.max_upload_bytes} bytes",
            error_data={"current": body.size, "limit": cfg.max_upload_bytes},
        )

    # Pre-upload dedup: client-supplied sha256 trusted only to skip an upload.
    if body.sha256:
        existing = await _find_existing_by_hash(kb_id, sha256=body.sha256)
        if existing is not None:
            logger.info(
                "Dedup hit (pre-upload): kb=%s sha256=%s existing_doc=%s status=%s",
                kb_id, body.sha256, existing.id, existing.status,
            )
            return CreateUploadResponse(
                dedup_hit=True, document=_dedup_response(existing),
            )

    doc_id = str(uuid.uuid4())
    staging_key = _staging_key(kb_id, doc_id, filename)
    obj_storage = await get_storage()
    try:
        upload_url = await obj_storage.presign_put_url(staging_key)
    except NotImplementedError:
        raise AppError(
            501, ErrorCode.UPLOAD_NOT_SUPPORTED,
            "Direct upload is not supported by this storage backend; "
            "use POST /documents/file",
        )

    expires_at = (
        datetime.now(timezone.utc)
        + timedelta(seconds=cfg.s3_presign_upload_expires)
    ).isoformat()
    return CreateUploadResponse(
        upload_id=_encode_upload_id(staging_key),
        upload_url=upload_url,
        method="PUT",
        expires_at=expires_at,
    )


@router.post(
    "/{kb_id}/documents/uploads/{upload_id}/complete",
    response_model=DocumentIngestResponse,
    status_code=201,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[_ingest_limiter],
)
async def complete_upload(
    kb_id: str, upload_id: str,
    request: Request,
    wait: bool = Query(
        False,
        description=(
            "When true, block until the parse stage is done (or timeout) "
            "and return the content in the response. Default false → "
            "immediate queued response; poll GET /documents/{id} for progress."
        ),
    ),
    profile: Literal["full", "fast", "metadata_only"] = Query("full"),
    language: str | None = Query(None),
):
    """Finalize a presigned upload: validate the staged object and ingest it.

    Order is security-critical: decode + tenant-prefix assert, then HEAD
    size-gate BEFORE any download (presigned PUT can't cap size at S3), then
    the full download + shared gates.
    """
    await _validate_kb(kb_id)
    cfg = get_settings()

    # 1. Decode + tenant isolation. Any malformed / foreign key is
    # indistinguishable from "no such upload".
    try:
        staging_key = _decode_upload_id(upload_id)
    except Exception:
        raise _upload_not_found()
    expected_prefix = _staging_prefix(kb_id)
    if not staging_key.startswith(expected_prefix):
        raise _upload_not_found()
    doc_id, _, filename = staging_key[len(expected_prefix):].partition("/")
    if not doc_id or not filename:
        raise _upload_not_found()

    obj_storage = await get_storage()

    # 2. HEAD size gate — reject oversize before pulling the body into memory.
    try:
        size, content_type = await obj_storage.head(staging_key)
    except NotImplementedError:
        raise AppError(
            501, ErrorCode.UPLOAD_NOT_SUPPORTED,
            "Direct upload is not supported by this storage backend",
        )
    except FileNotFoundError:
        raise _upload_not_found()
    if size > cfg.max_upload_bytes:
        _record_upload_reject(
            kb_id=kb_id, filename=filename, size=size,
            reason="too_large", limit=cfg.max_upload_bytes,
        )
        raise AppError(
            413, ErrorCode.UPLOAD_TOO_LARGE,
            f"File exceeds {cfg.max_upload_bytes} bytes",
            error_data={"current": size, "limit": cfg.max_upload_bytes},
        )

    # 3. Download once + run the shared gates (identical to /file).
    raw = await obj_storage.get(staging_key)
    page_count = _run_upload_gates(kb_id, filename, raw)

    # Per-KB dedup on the real bytes (same semantics as /file).
    file_hash_sha256 = hashlib.sha256(raw).hexdigest()
    legacy_md5 = hashlib.md5(raw).hexdigest()
    existing = await _find_existing_by_hash(
        kb_id, sha256=file_hash_sha256, md5=legacy_md5,
    )
    if existing is not None:
        logger.info(
            "Dedup hit (complete): kb=%s sha256=%s existing_doc=%s status=%s",
            kb_id, file_hash_sha256, existing.id, existing.status,
        )
        await obj_storage.delete(staging_key)
        return _dedup_response(existing)

    # 4. Promote staging -> final, drop staging, enqueue.
    final_key = _final_key(kb_id, doc_id, filename)
    await obj_storage.put(final_key, raw, content_type=content_type)
    await obj_storage.delete(staging_key)

    # Drop the upload buffer before enqueue so concurrent requests don't
    # stack large bodies each while waiting on the DB round-trip.
    raw = None  # noqa: F841

    # If _enqueue_ingest raises a non-IntegrityError here (e.g. DB/queue
    # outage) after the object was promoted to final_key and staging was
    # deleted, final_key is orphaned: no doc row, and staging is gone so a
    # same-upload_id retry gets 404. This window also exists in ingest_file
    # and is accepted; recovery is a fresh create_upload. A lifecycle rule on
    # upload_files/ would reclaim such orphans but is not currently configured.

    # Engine selection deferred until after the gates — no wasted call on
    # files that get rejected above (differs intentionally from ingest_file).
    selected_engine = registry.auto_select(filename=filename)
    try:
        return await _enqueue_ingest(
            kb_id,
            source=filename, storage_key=final_key,
            filename=filename, selected_engine=selected_engine,
            file_hash=None, file_hash_sha256=file_hash_sha256,
            doc_id=doc_id, wait=wait, page_count=page_count,
            processing_profile=profile,
            language=_extract_request_language(request, language),
        )
    except IntegrityError:
        # Concurrent/retried complete already created this doc_id (the PK).
        # doc_id is the idempotency key — return the existing doc, not a 500.
        async with get_session() as session:
            doc = await session.get(Document, doc_id)
        if doc is not None:
            return _dedup_response(doc)
        raise


async def _find_existing_by_hash(
    kb_id: str, *,
    sha256: str | None = None,
    md5: str | None = None,
) -> Document | None:
    """Return an existing live document for ``(kb_id, hash)``, if any.

    Only non-``failed`` rows count as live — a prior ``failed`` attempt
    shouldn't block a fresh retry.

    Pass ``sha256`` (new primary dedup key, W5-4) and/or ``md5`` (URL
    hashes still use MD5 since URL strings are low-entropy and MD5's
    collision weakness doesn't change risk there). For file content,
    callers pass ``sha256`` and the query also matches pre-migration
    rows whose only hash is legacy MD5, via a second lookup.
    """
    _LIVE_STATUSES = ("completed", "indexing", "queued", "parsing")
    async with get_session() as session:
        if sha256 is not None:
            result = await session.execute(
                select(Document)
                .where(
                    Document.kb_id == kb_id,
                    Document.file_hash_sha256 == sha256,
                    Document.status.in_(_LIVE_STATUSES),
                )
                .order_by(Document.created_at.desc())
                .limit(1)
            )
            hit = result.scalar_one_or_none()
            if hit is not None:
                return hit
        if md5 is not None:
            result = await session.execute(
                select(Document)
                .where(
                    Document.kb_id == kb_id,
                    Document.file_hash == md5,
                    Document.status.in_(_LIVE_STATUSES),
                )
                .order_by(Document.created_at.desc())
                .limit(1)
            )
            return result.scalar_one_or_none()
        return None


@router.post(
    "/{kb_id}/documents/url",
    response_model=DocumentIngestResponse,
    status_code=201,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[_ingest_limiter],
)
async def ingest_url(
    kb_id: str,
    body: DocumentURLRequest,
    request: Request,
    wait: bool = Query(False),
    profile: Literal["full", "fast", "metadata_only"] = Query("full"),
    language: str | None = Query(None),
):
    await validate_url(body.url)
    await _validate_kb(kb_id)

    # URL dedup: sha256 of the URL string. Also check the legacy MD5
    # so pre-W5-4 URL ingests still dedup instead of being re-enqueued.
    url_sha256 = hashlib.sha256(body.url.encode()).hexdigest()
    legacy_url_md5 = hashlib.md5(body.url.encode()).hexdigest()
    existing = await _find_existing_by_hash(
        kb_id, sha256=url_sha256, md5=legacy_url_md5,
    )
    if existing is not None:
        logger.info("URL dedup hit: kb=%s url=%s existing_doc=%s", kb_id, body.url, existing.id)
        return _dedup_response(existing)

    selected_engine = registry.auto_select(url=body.url)
    effective_profile = body.profile or profile
    effective_lang = _extract_request_language(request, body.language or language)
    return await _enqueue_ingest(
        kb_id,
        source=body.url, storage_key=None,
        filename="", selected_engine=selected_engine,
        file_hash=None, file_hash_sha256=url_sha256, wait=wait,
        # Placeholder only — the worker overwrites it with the page's
        # own title once the fetch succeeds. ``source`` keeps the full
        # URL, so the fetch and the dedup hash are unaffected.
        title=title_from_url(body.url),
        processing_profile=effective_profile,
        language=effective_lang,
    )


def _title_from_text(text: str) -> str:
    """First non-empty line, trimmed and capped at 80 chars.

    Mirrors the behaviour the user picked during design: text-input docs
    get a human-readable title from the body when the caller didn't
    supply one. The 80-char cap keeps it usable as a filename + UI label
    without surprising line-break injection from the body.
    """
    for line in text.splitlines():
        stripped = line.strip()
        if stripped:
            return stripped[:80]
    return ""


@router.post(
    "/{kb_id}/documents/text",
    response_model=DocumentIngestResponse,
    status_code=201,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[_ingest_limiter],
)
async def ingest_text(
    kb_id: str,
    body: DocumentTextRequest,
    request: Request,
    wait: bool = Query(False),
    profile: Literal["full", "fast", "metadata_only"] = Query("full"),
    language: str | None = Query(None),
):
    await _validate_kb(kb_id)

    cfg = get_settings()

    # Encode once: we need the bytes for both the size gate and the
    # sha256 dedup key, and for the storage put. Doing it three times
    # would double-allocate a multi-MB string for nothing.
    raw = body.text.encode("utf-8")
    if len(raw) > cfg.max_upload_bytes:
        # No filename yet — invent one for the metric so claimed_ext
        # buckets cleanly into ".txt" rather than "other".
        _record_upload_reject(
            kb_id=kb_id, filename="text-input.txt", size=len(raw),
            reason="too_large", limit=cfg.max_upload_bytes,
        )
        raise AppError(
            413, ErrorCode.UPLOAD_TOO_LARGE,
            f"Text exceeds {cfg.max_upload_bytes} bytes",
            error_data={"current": len(raw), "limit": cfg.max_upload_bytes},
        )

    # Per-KB sha256 dedup, same semantics as /file. Same text submitted
    # twice into one KB collapses to one doc — no MD5 lookup since text
    # ingestion is W6+ and never wrote legacy MD5 rows.
    file_hash_sha256 = hashlib.sha256(raw).hexdigest()
    existing = await _find_existing_by_hash(kb_id, sha256=file_hash_sha256)
    if existing is not None:
        logger.info(
            "Text dedup hit: kb=%s sha256=%s existing_doc=%s",
            kb_id, file_hash_sha256, existing.id,
        )
        return _dedup_response(existing)

    title = (body.title or "").strip() or _title_from_text(body.text)
    if not title:
        title = f"text-{file_hash_sha256[:8]}"
    # The .txt suffix is purely an internal storage detail (drives parser
    # selection via the markitdown registry entry). The user-facing
    # title and source intentionally don't include it — users care about
    # "My Note", not "My Note.txt".
    storage_filename = title if title.endswith(".txt") else f"{title}.txt"

    doc_id = str(uuid.uuid4())
    obj_storage = await get_storage()
    storage_key = _final_key(kb_id, doc_id, storage_filename)
    await obj_storage.put(storage_key, raw, content_type="text/plain; charset=utf-8")

    raw = None  # noqa: F841

    selected_engine = registry.auto_select(filename=storage_filename)
    effective_profile = body.profile or profile
    effective_lang = _extract_request_language(request, body.language or language)
    return await _enqueue_ingest(
        kb_id,
        source=title, storage_key=storage_key,
        filename=title, selected_engine=selected_engine,
        file_hash=None, file_hash_sha256=file_hash_sha256,
        doc_id=doc_id, wait=wait,
        processing_profile=effective_profile,
        language=effective_lang,
    )


@router.get("/{kb_id}/documents", response_model=DocumentListResponse)
async def list_documents(kb_id: str, offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=200)):
    await _validate_kb(kb_id)
    async with get_session() as session:
        total = await session.scalar(
            select(func.count()).select_from(Document)
            .where(Document.kb_id == kb_id, Document.kind == "document")
        )
        result = await session.execute(
            select(Document).where(Document.kb_id == kb_id, Document.kind == "document")
            .order_by(Document.created_at.desc())
            .offset(offset).limit(limit)
        )
        docs = result.scalars().all()
        return DocumentListResponse(
            total=total or 0, offset=offset, limit=limit,
            items=[_doc_to_response(doc) for doc in docs],
        )


@router.get("/{kb_id}/documents/{doc_id}", response_model=DocumentDetailResponse)
async def get_document(
    kb_id: str,
    doc_id: str,
    include_content: bool = Query(
        True,
        description=(
            "Set false for lightweight status polling: omits content & outline "
            "while still returning status, image_status, vision_status, and vision_progress."
        ),
    ),
    include_source_url: bool = Query(
        False,
        description=(
            "When true, inline source_type and source_url (presigned for uploaded files) "
            "to avoid a second round-trip to GET /documents/{id}/source_url."
        ),
    ),
    clean: bool = Query(
        False,
        description="When true, return post-processed clean Markdown.",
    ),
    plain_text: bool = Query(
        False,
        description="When true, strip Markdown/HTML markup and return clean prose (for plain-text / TTS consumers).",
    ),
):
    from parsers.postprocess import (
        clean_markdown,
        compute_document_profile,
        compute_vision_status,
        summarize_images,
    )

    if include_content:
        async with get_session() as session:
            result = await session.execute(
                select(Document)
                .options(selectinload(Document.images))
                .where(Document.id == doc_id, Document.kb_id == kb_id)
            )
            doc = result.scalar_one_or_none()
            if not doc:
                raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")
            img_dicts = _image_dicts_from_rows(doc.images or [])
            raw_content = doc.content or ""
    else:
        # Lightweight polling path: defer Document.content and project only
        # small summary columns from document_images instead of hydrating ORM rows.
        async with get_session() as session:
            result = await session.execute(
                select(Document)
                .options(defer(Document.content))
                .where(Document.id == doc_id, Document.kb_id == kb_id)
            )
            doc = result.scalar_one_or_none()
            if not doc:
                raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")
            img_rows = (await session.execute(
                select(
                    DocumentImage.image_index,
                    DocumentImage.width,
                    DocumentImage.height,
                    DocumentImage.category,
                    DocumentImage.vision_status,
                ).where(DocumentImage.doc_id == doc_id)
            )).all()
            img_dicts = [
                {
                    "index": r[0], "width": r[1], "height": r[2],
                    "category": r[3] or "", "vision_status": r[4] or "pending",
                }
                for r in img_rows
            ]
            raw_content = ""

    doc_image_status = _safe_str(doc, "image_status", "")
    img_summary = summarize_images(img_dicts)
    vision_status = compute_vision_status(img_summary, image_status=doc_image_status)
    vision_progress = VisionProgress(
        total=img_summary["total"],
        completed=img_summary["vision_completed"],
        pending=img_summary["vision_pending"],
        failed=img_summary["vision_failed"],
        skipped=img_summary["vision_skipped"],
    )

    source_type: str | None = None
    source_url: str | None = None
    if include_source_url:
        if _safe_opt_str(doc, "storage_key"):
            obj_storage = await get_storage()
            source_type = "file"
            source_url = await obj_storage.presign_url(doc.storage_key)
        else:
            source_type = "url"
            source_url = doc.source

    if include_content:
        doc_source_type = "file" if _safe_opt_str(doc, "storage_key") else "url"
        if plain_text or clean:
            out_content = clean_markdown(
                raw_content,
                source_type=doc_source_type,
                plain_text=plain_text,
            )
        else:
            out_content = raw_content
        outline = extract_outline(raw_content) if raw_content else []
        doc_profile = (
            DocumentProfileResponse(**compute_document_profile(
                raw_content,
                source=doc.source or "",
                source_type=doc_source_type,
                page_count=_safe_int(doc, "page_count"),
                images=img_dicts,
                image_status=doc_image_status,
            ))
            if raw_content or img_dicts
            else None
        )
    else:
        out_content = ""
        outline = []
        doc_profile = None

    return DocumentDetailResponse(
        id=doc.id, kb_id=doc.kb_id, title=doc.title, source=doc.source,
        chunk_count=doc.chunk_count,
        status=doc.status, index_status=doc.index_status, error_msg=doc.error_msg,
        created_at=doc.created_at.isoformat(),
        content=out_content,
        outline=[OutlineItem(**item) for item in outline],
        image_count=img_summary["total"],
        image_status=doc.image_status,
        page_count=_safe_int(doc, "page_count"),
        language=_safe_opt_str(doc, "language"),
        processing_profile=_safe_str(doc, "processing_profile", "full"),
        vision_status=vision_status,
        vision_progress=vision_progress,
        source_type=source_type,
        source_url=source_url,
        doc_profile=doc_profile,
        **error_fields(doc.error_code),
        **_edit_fields(doc),
    )


@router.get("/{kb_id}/documents/{doc_id}/structure", response_model=DocumentStructureResponse)
async def get_document_structure(
    kb_id: str,
    doc_id: str,
    exclude_decorative: bool = Query(
        False,
        description="When true, omit decorative images (QR codes, banners, dividers) from images[] and section bindings.",
    ),
    prefer_edited: bool = Query(
        False,
        description="When true, build sections and profile from the caller's latest UTF-8 edited rendition when present.",
    ),
):
    """Structured sections IR (headings / slides + speaker notes / anchored images)
    plus deterministic document profile and hydrated image metadata.
    """
    from api.routes.edited import resolve_document_text
    from api.routes.images import build_image_responses
    from parsers.postprocess import (
        clean_markdown,
        compute_document_profile,
        extract_sections,
    )

    async with get_session() as session:
        result = await session.execute(
            select(Document).where(Document.id == doc_id, Document.kb_id == kb_id)
        )
        doc = result.scalar_one_or_none()
        if not doc:
            raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")
        img_result = await session.execute(
            select(DocumentImage)
            .where(DocumentImage.doc_id == doc_id)
            .order_by(DocumentImage.image_index)
        )
        db_images = list(img_result.scalars().all())

    all_img_dicts = _image_dicts_from_rows(db_images)
    images = await build_image_responses(
        db_images, kb_id=kb_id, doc_id=doc_id, exclude_decorative=exclude_decorative,
    )
    doc_source_type = "file" if _safe_opt_str(doc, "storage_key") else "url"
    raw_content, content_source = await resolve_document_text(
        doc, prefer_edited=prefer_edited,
    )
    cleaned = clean_markdown(raw_content, source_type=doc_source_type)
    img_dicts_for_sections = [im.model_dump() for im in images]
    sections = extract_sections(cleaned, img_dicts_for_sections)
    profile = DocumentProfileResponse(**compute_document_profile(
        cleaned,
        source=doc.source or "",
        source_type=doc_source_type,
        page_count=_safe_int(doc, "page_count"),
        images=all_img_dicts,
        image_status=_safe_str(doc, "image_status", ""),
    ))
    return DocumentStructureResponse(
        doc_id=doc.id,
        kb_id=doc.kb_id,
        title=doc.title,
        source=doc.source,
        status=doc.status,
        content_source=content_source,
        doc_profile=profile,
        sections=[DocumentSectionItem(**s) for s in sections],
        images=images,
    )


@router.post(
    "/{kb_id}/documents/{doc_id}/context",
    response_model=DocumentContextResponse,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[Depends(rate_limit(
        "query",
        rate=lambda: get_settings().ratelimit_query_per_min,
        per_seconds=60,
    ))],
)
async def pack_document_context(
    kb_id: str,
    doc_id: str,
    body: DocumentContextRequest,
):
    """Budget-aware context packing for downstream LLM/agent workflows.

    Replaces blind head-truncation on long documents:
      * Short docs (``<= max_chars``) return full cleaned content + usable images.
      * Long docs + ``query`` select the highest-relevance complete sections
        (using vector retrieval when indexed, plus lexical section scoring).
      * Long docs without ``query`` preserve outline, intro, conclusion, and
        data-dense paragraphs proportionally across all sections.
    """
    from api.routes.edited import resolve_document_text
    from api.routes.images import build_image_responses
    from parsers.postprocess import compute_document_profile, pack_context

    async with get_session() as session:
        result = await session.execute(
            select(Document).where(Document.id == doc_id, Document.kb_id == kb_id)
        )
        doc = result.scalar_one_or_none()
        if not doc:
            raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")
        img_result = await session.execute(
            select(DocumentImage)
            .where(DocumentImage.doc_id == doc_id)
            .order_by(DocumentImage.image_index)
        )
        db_images = list(img_result.scalars().all())

    all_img_dicts = _image_dicts_from_rows(db_images)
    raw_content, content_source = await resolve_document_text(
        doc, prefer_edited=body.prefer_edited,
    )

    # Optional semantic retrieval boost when query is given and index exists.
    retrieved_chunks: list[dict] = []
    if (
        body.query
        and body.query.strip()
        and body.use_retrieval
        and len(raw_content) > body.max_chars
        and doc.index_status == "completed"
        and get_settings().enable_indexing
    ):
        try:
            from rag.embedder import get_embedder
            embedder = get_embedder()
            q_emb = await embedder.embed(body.query.strip())
            async with await PgVectorStore.create() as store:
                hits = await store.vector_search(q_emb, kb_id, top_k=20, doc_ids=[doc_id])
            retrieved_chunks = [
                {"content": h.content, "score": h.score, "parent_id": h.parent_id}
                for h in hits
                if h.doc_id == doc_id
            ]
        except Exception:
            logger.warning(
                "pack_document_context: vector retrieval fallback to lexical for doc=%s",
                doc_id, exc_info=True,
            )

    doc_source_type = "file" if _safe_opt_str(doc, "storage_key") else "url"
    packed = pack_context(
        raw_content,
        max_chars=body.max_chars,
        query=body.query,
        source_type=doc_source_type,
        images=all_img_dicts,
        exclude_decorative=body.exclude_decorative,
        retrieved_chunks=retrieved_chunks,
    )

    # Hydrate presigned URLs only for images that survived packing.
    images_out = []
    if body.include_images and packed["images"]:
        keep_indices = {im["index"] for im in packed["images"] if im.get("index") is not None}
        selected_db_images = [img for img in db_images if img.image_index in keep_indices]
        images_out = await build_image_responses(
            selected_db_images,
            kb_id=kb_id,
            doc_id=doc_id,
            exclude_decorative=body.exclude_decorative,
        )

    profile = DocumentProfileResponse(**compute_document_profile(
        raw_content,
        source=doc.source or "",
        source_type=doc_source_type,
        page_count=_safe_int(doc, "page_count"),
        images=all_img_dicts,
        image_status=_safe_str(doc, "image_status", ""),
    ))

    return DocumentContextResponse(
        doc_id=doc.id,
        kb_id=doc.kb_id,
        title=doc.title,
        strategy=packed["strategy"],
        content_source=content_source,
        truncated=packed["truncated"],
        total_chars=packed["total_chars"],
        returned_chars=packed["returned_chars"],
        outline=[OutlineItem(**item) for item in packed["outline"]],
        content=packed["content"],
        selected_section_indexes=packed["selected_section_indexes"],
        doc_profile=profile,
        images=images_out,
    )


@router.post(
    "/{kb_id}/documents/{doc_id}/enrich",
    response_model=DocumentEnrichResponse,
    status_code=202,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[_ingest_limiter],
)
async def enrich_document(
    kb_id: str,
    doc_id: str,
    body: DocumentEnrichRequest,
    request: Request,
):
    """Idempotently trigger missing or upgraded async stages on an existing document.

    Enables "upload fast first, switch downstream mode later" without re-uploading:
      * ``parse=True``: parse a ``metadata_only`` document into full text/images.
      * ``vision="standard"|"detailed"``: run or upgrade image vision analysis
        (with optional per-request ``language`` override).
      * ``index=True``: build pgvector retrieval index for a ``fast`` / skipped doc.
    """
    from api.image_stream import _MIN_VISION_DIM
    from worker.queue import enqueue_in_session

    lang = _extract_request_language(request, body.language)
    enqueued: list[str] = []

    async with get_session() as session:
        result = await session.execute(
            select(Document).where(Document.id == doc_id, Document.kb_id == kb_id)
        )
        doc = result.scalar_one_or_none()
        if not doc:
            raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")

        if _safe_str(doc, "kind", "document") != "document" and (body.parse or body.index):
            raise AppError(
                400, ErrorCode.VALIDATION_ERROR,
                "parse/index enrichment is only supported for standard documents",
            )

        lang_changed = bool(lang and lang != doc.language)
        if lang_changed:
            doc.language = lang

        # 1. Upgrade metadata_only -> parse_document (idempotent while queued/parsing)
        if body.parse and not (doc.content or "").strip() and doc.status not in ("queued", "parsing"):
            selected_engine = doc.parse_engine or registry.auto_select(
                filename=doc.source if doc.storage_key else "",
                url="" if doc.storage_key else doc.source,
            )
            doc.status = "queued"
            doc.processing_profile = "full" if (body.vision and body.index) else "fast"
            parse_payload: dict = {
                "doc_id": doc_id,
                "kb_id": kb_id,
                "storage_key": doc.storage_key,
                "source": doc.source,
                "filename": doc.source if doc.storage_key else "",
                "selected_engine": selected_engine,
                "processing_profile": doc.processing_profile,
                "run_vision": bool(body.vision),
                "run_index": bool(body.index),
                "force": True,
            }
            if doc.language:
                parse_payload["language"] = doc.language
            if body.vision:
                parse_payload["vision_detail"] = body.vision
            enqueue_in_session(session, "parse_document", parse_payload)
            enqueued.append("parse_document")
        elif doc.status not in ("queued", "parsing"):
            # 2. On-demand or upgraded image vision analysis
            if body.vision:
                cfg = get_settings()
                if cfg.vision_base_url:
                    img_rows = (await session.execute(
                        select(DocumentImage).where(DocumentImage.doc_id == doc_id)
                    )).scalars().all()
                    upgrade = body.force_vision or body.vision == "detailed" or lang_changed
                    needs_vision = False
                    for img in img_rows:
                        w = _safe_int(img, "width")
                        h = _safe_int(img, "height")
                        dim_ok = (w is None or h is None) or (w >= _MIN_VISION_DIM and h >= _MIN_VISION_DIM)
                        if not body.force_vision and not dim_ok:
                            continue
                        # Stay idempotent while an analyze_images job is already in flight
                        # for this image unless force_vision or language explicitly changed.
                        if img.vision_status == "pending" and not body.force_vision and not lang_changed:
                            continue
                        if upgrade or img.vision_status in ("skipped", "failed"):
                            img.vision_status = "pending"
                            needs_vision = True
                    if needs_vision:
                        vision_payload: dict = {
                            "kb_id": kb_id,
                            "doc_id": doc_id,
                            "detail": body.vision,
                            # Never pass force=True here unless force_vision is explicit:
                            # eligible rows were already reset to "pending" above so
                            # handle_analyze_images respects the dimension gate.
                            # Keep pHash cache enabled on language-only switches (cache is
                            # already keyed by target language), skip only on detailed/force.
                            "skip_cache": bool(body.force_vision or body.vision == "detailed"),
                        }
                        if doc.language:
                            vision_payload["language"] = doc.language
                        enqueue_in_session(session, "analyze_images", vision_payload)
                        enqueued.append("analyze_images")

            # 3. On-demand vector indexing (idempotent while pending/completed,
            #    except when prefer_edited=True explicitly requests re-indexing
            #    from a stored edited rendition).
            has_edited_key = bool(_safe_opt_str(doc, "edited_storage_key"))
            allow_reindex = bool(body.prefer_edited and has_edited_key)
            if (
                body.index
                and get_settings().enable_indexing
                and (
                    (allow_reindex and doc.index_status != "pending")
                    or (doc.index_status not in ("completed", "pending") and (doc.content or "").strip())
                )
            ):
                doc.index_status = "pending"
                index_payload: dict = {"doc_id": doc_id, "kb_id": kb_id}
                if allow_reindex:
                    index_payload["use_edited"] = True
                enqueue_in_session(session, "index_document", index_payload)
                enqueued.append("index_document")

        await session.commit()
        return DocumentEnrichResponse(
            doc_id=doc.id,
            kb_id=doc.kb_id,
            enqueued=enqueued,
            status=doc.status,
            index_status=doc.index_status,
            image_status=doc.image_status,
        )


@router.get("/{kb_id}/documents/{doc_id}/source_url", response_model=DocumentSourceURLResponse)
async def get_document_source_url(kb_id: str, doc_id: str):
    async with get_session() as session:
        result = await session.execute(
            select(Document).where(Document.id == doc_id, Document.kb_id == kb_id)
        )
        doc = result.scalar_one_or_none()
        if not doc:
            raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")

    if doc.storage_key:
        obj_storage = await get_storage()
        url = await obj_storage.presign_url(doc.storage_key)
        return DocumentSourceURLResponse(
            doc_id=doc.id, source_type="file", url=url, object_key=doc.storage_key
        )
    else:
        return DocumentSourceURLResponse(doc_id=doc.id, source_type="url", url=doc.source)


# Parse is still running (or about to): a reparse now would race the
# in-flight worker over the same images prefix and Document row.
_REPARSE_BUSY_STATUSES = {"queued", "parsing", "indexing"}


@router.post(
    "/{kb_id}/documents/{doc_id}/reparse",
    response_model=DocumentResponse,
    status_code=202,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[_ingest_limiter],
)
async def reparse_document(kb_id: str, doc_id: str):
    """Re-run parse on an existing document in place, keeping its doc_id.

    For docs whose parse "succeeded" but came out degraded — e.g. a PDF
    that fell back from paddle to pdfium and lost every image. Callers
    keep their doc_id references; the stored source is parsed again with
    today's engine chain. Previous parse output (images, chunks) is
    dropped first, so image numbering restarts from scratch. Edited
    renditions live under ``edits/`` and are untouched (see edited.py).
    """
    from worker.queue import enqueue_in_session
    from worker.retry_dead_docs import build_parse_payload

    async with get_session() as session:
        doc = (await session.execute(
            select(Document).where(Document.id == doc_id, Document.kb_id == kb_id)
        )).scalar_one_or_none()
        if not doc:
            raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")
        if doc.kind != "document":
            raise AppError(400, ErrorCode.VALIDATION_ERROR,
                           f"Reparse is not supported for {doc.kind} documents")
        busy = doc.status in _REPARSE_BUSY_STATUSES or await session.scalar(
            select(exists().where(
                Task.payload["doc_id"].as_string() == doc_id,
                Task.status.in_(("pending", "running")),
            ))
        )
        if busy:
            raise AppError(409, ErrorCode.INGEST_BUSY,
                           "Document is still being processed; retry later")

        payload = build_parse_payload(doc)

        # Clear old output before the new task can start writing: new
        # image uploads reuse the same prefix and could collide on name.
        async with await PgVectorStore.create() as store:
            await store.delete_by_doc(doc_id)
        obj_storage = await get_storage()
        await obj_storage.delete_prefix(f"images/{kb_id}/{doc_id}/")

        await session.execute(sa_delete(DocumentImage).where(DocumentImage.doc_id == doc_id))
        doc.status = "queued"
        doc.parse_engine = payload["selected_engine"]
        doc.image_status = "pending"
        doc.index_status = "pending"
        doc.chunk_count = 0
        doc.error_msg = ""
        doc.error_type = None
        doc.error_trace = None
        doc.error_code = None
        enqueue_in_session(session, "parse_document", payload)
        await session.commit()
        await session.refresh(doc)
        logger.info("reparse_document: doc=%s re-enqueued engine=%s",
                    doc_id, payload["selected_engine"])
        return _doc_to_response(doc)


@router.delete("/{kb_id}/documents/{doc_id}", status_code=204)
async def delete_document(kb_id: str, doc_id: str):
    async with get_session() as session:
        result = await session.execute(
            select(Document).where(Document.id == doc_id, Document.kb_id == kb_id)
        )
        doc = result.scalar_one_or_none()
        if not doc:
            raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")

        async with await PgVectorStore.create() as store:
            await store.delete_by_doc(doc_id)

        # Clean up S3 files (uploaded doc + images)
        obj_storage = await get_storage()
        if doc.storage_key:
            await obj_storage.delete(doc.storage_key)
        await obj_storage.delete_prefix(f"images/{kb_id}/{doc_id}/")
        # Every edited rendition, including superseded and withdrawn ones —
        # those keep their objects on purpose (see api/routes/edited.py), so
        # deleting the document is the only point they get reclaimed. Must
        # stay in sync with ``edited._edit_prefix``.
        await obj_storage.delete_prefix(f"edits/{kb_id}/{doc_id}/")

        await session.delete(doc)
        await session.commit()
