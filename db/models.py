import uuid
from datetime import datetime
from typing import Optional
from sqlalchemy import JSON, String, Text, DateTime, Integer, ForeignKey, func
from sqlalchemy.orm import Mapped, mapped_column, relationship, validates
from db.base import Base


def _uuid() -> str:
    return str(uuid.uuid4())


# Width of ``Document.title``. Exported so callers that build a title
# from unbounded input (URLs, parser output) share one number with the
# column instead of hardcoding 500 in a handful of places.
TITLE_MAX_LEN = 500


class KnowledgeBase(Base):
    __tablename__ = "knowledge_bases"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="", server_default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    # End user who created the KB (JWT ``uid``); NULL = created by a service,
    # or before ownership was recorded. See api/kb_access.py.
    owner_uid: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    # Team scope the creator was acting in (``meta.stid``); audit only.
    owner_team_id: Mapped[str | None] = mapped_column(String(64), nullable=True)

    documents: Mapped[list["Document"]] = relationship(
        back_populates="knowledge_base", cascade="all, delete-orphan"
    )


class Document(Base):
    __tablename__ = "documents"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    kb_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("knowledge_bases.id", ondelete="CASCADE"), nullable=False
    )
    title: Mapped[str] = mapped_column(String(TITLE_MAX_LEN), default="", server_default="")
    source: Mapped[str] = mapped_column(Text, default="", server_default="")
    storage_key: Mapped[str | None] = mapped_column(Text, nullable=True, default=None)
    # Legacy MD5 hash kept as read-only fallback during the W5-4
    # migration window. New writes populate ``file_hash_sha256`` and
    # leave MD5 NULL; dedup reads check sha256 first and only fall
    # back to MD5 when sha256 is NULL (pre-migration rows). Drop this
    # column in a later migration once all live rows have sha256.
    file_hash: Mapped[str | None] = mapped_column(
        String(32), nullable=True, default=None, index=True,
    )
    file_hash_sha256: Mapped[str | None] = mapped_column(
        String(64), nullable=True, default=None, index=True,
    )
    parse_engine: Mapped[str] = mapped_column(String(50), default="", server_default="")
    chunk_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    status: Mapped[str] = mapped_column(
        String(20), default="indexing", server_default="indexing", nullable=False
    )
    content: Mapped[str] = mapped_column(Text, default="", server_default="")
    # error_msg: short human summary (UI-facing, bounded so an error with a
    #   3MB pdfium traceback doesn't balloon the doc list response).
    # error_type: structured outcome label — one of {parse_error,
    #   empty_content, too_large, url_fetch_error, permanent, ...}.
    #   Matches the DOCUMENT_OUTCOMES prom label so digest SQL and
    #   Grafana Prom panels agree on category. Indexing failures do NOT
    #   land here — they leave status="completed" and set index_status=
    #   "failed"; the per-attempt index error detail lives in tasks.error.
    # error_trace: full Python traceback, uncapped. Populated only for
    #   parse-stage paths that raise (parse_error) — not for deterministic
    #   terminal states (empty_content, too_large) and not for indexing
    #   failures (best-effort; see index_status / tasks.error).
    error_msg: Mapped[str] = mapped_column(Text, default="", server_default="")
    error_type: Mapped[str | None] = mapped_column(String(32), nullable=True, default=None)
    # Frontend-facing structured error code (api.errors.ErrorCode). NULL for
    # success and for legacy failed rows created before this column. Distinct
    # from error_type (internal outcome label feeding digest/monitoring):
    # error_code is the granular, stable code the API exposes; retryable and
    # suggested_action are derived from it at serialize time via ERROR_META.
    error_code: Mapped[int | None] = mapped_column(Integer, nullable=True, default=None)
    error_trace: Mapped[str | None] = mapped_column(Text, nullable=True, default=None)
    image_status: Mapped[str] = mapped_column(
        String(20), default="none", server_default="none", nullable=False,
    )
    # Retrieval-index lifecycle, orthogonal to `status` (which tracks the
    # parse/document lifecycle) — same pattern as `image_status`.
    #   skipped   — indexing disabled, or no indexable text (empty/image_only)
    #   pending   — enqueued / in flight
    #   completed — chunks embedded + upserted into pgvector
    #   failed    — embedding/upsert gave up; document is still usable
    index_status: Mapped[str] = mapped_column(
        String(20), default="pending", server_default="pending", nullable=False,
    )
    # PDF pages / PPTX slides. NULL for non-paginated sources (docx,
    # html, plain text) and for legacy binary .doc — Word's pagination
    # is a render-time concept, so there's no honest static answer.
    page_count: Mapped[int | None] = mapped_column(Integer, nullable=True, default=None)
    # Document kind. "document" (default, RAG-ingested) or "site_capture"
    # (website capture: SiteProfile JSON below, not indexed). Lets the normal
    # document list filter captures out without a separate table.
    kind: Mapped[str] = mapped_column(
        String(20), default="document", server_default="document", nullable=False,
    )
    # SiteProfile JSON for site_capture kind; NULL otherwise. Stores storage
    # keys (not presigned URLs) — the API hydrates fresh URLs at read time.
    profile: Mapped[dict | None] = mapped_column(JSON, nullable=True, default=None)
    # Pointer to a caller-supplied *edited* rendition of this document —
    # downstream consumers clean up our parse output and store the result
    # back. Deliberately orthogonal to ``content``: ``content`` remains our
    # parse output and stays the only input to chunking/embedding, so an
    # edit can never be clobbered by a re-parse (and never silently changes
    # retrieval). The body lives in object storage under
    # ``edits/{kb_id}/{doc_id}/{revision}/{filename}``; only the key is
    # persisted here.
    #
    # ``edited_revision`` is monotonic and bumped atomically per write, so
    # concurrent writers never collide on a key. DELETE .../edited clears
    # the key and timestamp but deliberately leaves the counter alone —
    # resetting it would let a later write reuse a withdrawn revision's key.
    edited_storage_key: Mapped[str | None] = mapped_column(
        Text, nullable=True, default=None,
    )
    edited_revision: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", nullable=False,
    )
    edited_at: Mapped[datetime | None] = mapped_column(
        DateTime, nullable=True, default=None,
    )
    # Optional per-request locale (BCP-47, e.g. "ja-JP", "en-US", "zh-CN")
    # captured at ingest so async vision and retries honor caller language.
    language: Mapped[str | None] = mapped_column(
        String(32), nullable=True, default=None,
    )
    # Ingest processing profile: "full" (default) | "fast" | "metadata_only".
    processing_profile: Mapped[str] = mapped_column(
        String(20), default="full", server_default="full", nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())

    knowledge_base: Mapped["KnowledgeBase"] = relationship(back_populates="documents")
    images: Mapped[list["DocumentImage"]] = relationship(
        back_populates="document", cascade="all, delete-orphan"
    )

    @validates("title")
    def _clamp_title(self, _key: str, value):
        """Titles come from unbounded input — a raw URL when the caller
        gave no filename, or whatever a parser pulled out of a page —
        and Postgres hard-errors on overflow instead of truncating, so
        one long URL used to fail the whole INSERT with a 500. Enforced
        here rather than at each call site because ``update_doc`` writes
        via setattr, which routes every worker update through this too.
        """
        if value is None:
            return None
        return value[:TITLE_MAX_LEN]


class DocumentImage(Base):
    __tablename__ = "document_images"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    doc_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("documents.id", ondelete="CASCADE"), nullable=False
    )
    kb_id: Mapped[str] = mapped_column(String(36), nullable=False)
    storage_key: Mapped[str] = mapped_column(Text, nullable=False)
    filename: Mapped[str] = mapped_column(String(500), nullable=False)
    width: Mapped[int | None] = mapped_column(Integer, nullable=True)
    height: Mapped[int | None] = mapped_column(Integer, nullable=True)
    alt: Mapped[str] = mapped_column(Text, default="", server_default="")
    context: Mapped[str] = mapped_column(Text, default="", server_default="")
    section_title: Mapped[str] = mapped_column(Text, default="", server_default="")
    description: Mapped[str] = mapped_column(Text, default="", server_default="")
    category: Mapped[str] = mapped_column(String(32), default="", server_default="")
    verbatim_text: Mapped[str] = mapped_column(Text, default="", server_default="")
    vision_language: Mapped[str | None] = mapped_column(String(32), nullable=True, default=None)
    vision_status: Mapped[str] = mapped_column(
        String(20), default="pending", server_default="pending", nullable=False
    )
    image_index: Mapped[int] = mapped_column(Integer, nullable=False)
    # 1-based page number for paginated source docs (PDF). Nullable
    # because non-paginated formats (docx, html) and pre-existing rows
    # have no meaningful page.
    page: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # Perceptual hash (phash) of the image bytes. 16-hex-char string =
    # 64-bit hash. Populated at upload time when possible; nullable so
    # rows that predate W3-f (or where PIL couldn't decode the bytes)
    # don't block inserts. Dedup lookup uses indexed equality now,
    # Hamming-distance LSH later once we have real-traffic phash data.
    phash: Mapped[str | None] = mapped_column(
        String(16), nullable=True, index=True, default=None,
    )
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())

    document: Mapped["Document"] = relationship(back_populates="images")


class Task(Base):
    """Persistent task queue backed by PG + FOR UPDATE SKIP LOCKED.

    Replaces asyncio.create_task for background work (index, vision, etc.) so
    tasks survive process restarts and crashes, and worker OOM doesn't lose
    the job — it retries automatically.
    """
    __tablename__ = "tasks"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    task_type: Mapped[str] = mapped_column(String(50), nullable=False)
    payload: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(
        String(20), default="pending", server_default="pending", nullable=False,
    )
    priority: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    max_attempts: Mapped[int] = mapped_column(Integer, default=3, server_default="3")
    error: Mapped[str] = mapped_column(Text, default="", server_default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    locked_until: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
