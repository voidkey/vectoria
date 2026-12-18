"""Server-Sent Events (SSE) stream for real-time document processing progress.

Replaces high-frequency status polling with a single lightweight stream:
  * Emits an immediate ``event: status`` snapshot on connect.
  * Pushes ``event: status`` on every state transition (sub-100ms via Redis
    Pub/Sub when configured, with automatic DB poll safety-net fallback).
  * Sends SSE keepalive comments (``: keepalive``) every 15 s to survive
    reverse-proxy idle timeouts.
  * Emits ``event: done`` and closes once the document reaches terminal state.
"""
from __future__ import annotations

import json
import time
from typing import Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.orm import defer

from api.errors import AppError, ErrorCode, error_fields
from db.base import get_session
from db.models import Document, DocumentImage, KnowledgeBase
from infra.events import wait_for_doc_wakeups, wait_for_docs_wakeups
from parsers.postprocess import compute_vision_status, summarize_images

router = APIRouter(prefix="/knowledgebases")

_TERMINAL_VISION_STATUSES = frozenset({"completed", "partial", "failed", "none", "skipped"})
_KEEPALIVE_INTERVAL = 15.0
_MAX_KB_EVENT_DOCS = 50


def _build_snapshot(doc: Document, img_rows: list[tuple]) -> dict[str, Any]:
    img_dicts = [
        {
            "index": r[0], "width": r[1], "height": r[2],
            "category": r[3] or "", "vision_status": r[4] or "pending",
        }
        for r in img_rows
    ]
    img_summary = summarize_images(img_dicts)
    image_status = getattr(doc, "image_status", None) or "none"
    vision_status = compute_vision_status(img_summary, image_status=image_status)
    return {
        "doc_id": doc.id,
        "kb_id": doc.kb_id,
        "status": doc.status,
        "index_status": doc.index_status,
        "image_status": image_status,
        "vision_status": vision_status,
        "vision_progress": {
            "total": img_summary["total"],
            "completed": img_summary["vision_completed"],
            "pending": img_summary["vision_pending"],
            "failed": img_summary["vision_failed"],
            "skipped": img_summary["vision_skipped"],
        },
        "page_count": getattr(doc, "page_count", None),
        "error_msg": doc.error_msg or "",
        **error_fields(getattr(doc, "error_code", None)),
    }


async def _load_doc_snapshot(kb_id: str, doc_id: str) -> dict[str, Any] | None:
    """Lightweight DB projection (defers Document.content) for SSE updates."""
    async with get_session() as session:
        doc = (await session.execute(
            select(Document)
            .options(defer(Document.content))
            .where(Document.id == doc_id, Document.kb_id == kb_id)
        )).scalar_one_or_none()
        if doc is None:
            return None
        img_rows = (await session.execute(
            select(
                DocumentImage.image_index,
                DocumentImage.width,
                DocumentImage.height,
                DocumentImage.category,
                DocumentImage.vision_status,
            ).where(DocumentImage.doc_id == doc_id)
        )).all()
    return _build_snapshot(doc, list(img_rows))


async def _load_doc_snapshots_batch(
    kb_id: str, doc_ids: list[str],
) -> dict[str, dict[str, Any]]:
    """Batch-load lightweight snapshots for up to ``_MAX_KB_EVENT_DOCS`` docs."""
    if not doc_ids:
        return {}
    async with get_session() as session:
        docs = (await session.execute(
            select(Document)
            .options(defer(Document.content))
            .where(Document.kb_id == kb_id, Document.id.in_(doc_ids))
        )).scalars().all()
        found_ids = [d.id for d in docs]
        imgs_by_doc: dict[str, list[tuple]] = {}
        if found_ids:
            img_rows = (await session.execute(
                select(
                    DocumentImage.doc_id,
                    DocumentImage.image_index,
                    DocumentImage.width,
                    DocumentImage.height,
                    DocumentImage.category,
                    DocumentImage.vision_status,
                ).where(DocumentImage.doc_id.in_(found_ids))
            )).all()
            for r in img_rows:
                imgs_by_doc.setdefault(r[0], []).append(r[1:])
    return {d.id: _build_snapshot(d, imgs_by_doc.get(d.id, [])) for d in docs}


def _is_terminal(snapshot: dict[str, Any], *, wait_vision: bool) -> bool:
    if snapshot["status"] == "failed":
        return True
    if snapshot["status"] == "completed":
        if not wait_vision:
            return True
        return snapshot["vision_status"] in _TERMINAL_VISION_STATUSES
    return False


def _sse_frame(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


@router.get("/{kb_id}/documents/{doc_id}/events")
async def stream_document_events(
    kb_id: str,
    doc_id: str,
    request: Request,
    wait_vision: bool = Query(
        True,
        description="Wait until vision analysis reaches a terminal state before closing.",
    ),
    max_seconds: int = Query(
        300, ge=5, le=600,
        description="Maximum stream lifetime in seconds before closing gracefully.",
    ),
):
    """Stream real-time document ingestion & vision progress via Server-Sent Events."""
    initial = await _load_doc_snapshot(kb_id, doc_id)
    if initial is None:
        raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")

    async def _event_stream():
        yield _sse_frame("status", initial)
        if _is_terminal(initial, wait_vision=wait_vision):
            yield _sse_frame("done", initial)
            return

        last_sent = initial
        deadline = time.monotonic() + max_seconds
        last_keepalive = time.monotonic()

        async for _trigger in wait_for_doc_wakeups(doc_id, poll_fallback_seconds=2.0):
            if await request.is_disconnected():
                break
            now = time.monotonic()
            if now >= deadline:
                yield _sse_frame("timeout", last_sent)
                break

            snap = await _load_doc_snapshot(kb_id, doc_id)
            if snap is None:
                yield _sse_frame("deleted", {"doc_id": doc_id, "kb_id": kb_id})
                break

            if snap != last_sent:
                yield _sse_frame("status", snap)
                last_sent = snap
                last_keepalive = now
                if _is_terminal(snap, wait_vision=wait_vision):
                    yield _sse_frame("done", snap)
                    break
            elif now - last_keepalive >= _KEEPALIVE_INTERVAL:
                yield ": keepalive\n\n"
                last_keepalive = now

    return StreamingResponse(
        _event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


def _kb_done_payload(
    kb_id: str,
    ordered_ids: list[str],
    snapshots: dict[str, dict[str, Any]],
    deleted_ids: set[str],
) -> dict[str, Any]:
    completed = sum(1 for s in snapshots.values() if s["status"] == "completed")
    failed = sum(1 for s in snapshots.values() if s["status"] == "failed")
    return {
        "kb_id": kb_id,
        "total": len(ordered_ids),
        "completed": completed,
        "failed": failed,
        "deleted": len(deleted_ids),
        "documents": [snapshots[did] for did in ordered_ids if did in snapshots],
    }


@router.get("/{kb_id}/events")
async def stream_kb_document_events(
    kb_id: str,
    request: Request,
    doc_ids: str = Query(
        ...,
        description="Comma-separated document IDs (1..50) to multiplex on a single SSE stream.",
    ),
    wait_vision: bool = Query(
        True,
        description="Wait until every watched document's vision analysis reaches a terminal state.",
    ),
    max_seconds: int = Query(
        300, ge=5, le=600,
        description="Maximum stream lifetime in seconds before closing gracefully.",
    ),
):
    """Stream real-time progress for multiple documents in a KB over one SSE connection."""
    ordered_ids = list(dict.fromkeys(
        part.strip() for part in doc_ids.split(",") if part.strip()
    ))
    if not ordered_ids:
        raise AppError(422, ErrorCode.VALIDATION_ERROR, "doc_ids must contain at least one document id")
    if len(ordered_ids) > _MAX_KB_EVENT_DOCS:
        raise AppError(
            422, ErrorCode.VALIDATION_ERROR,
            f"doc_ids accepts at most {_MAX_KB_EVENT_DOCS} document ids per stream",
        )

    async with get_session() as session:
        kb = (await session.execute(
            select(KnowledgeBase.id).where(KnowledgeBase.id == kb_id)
        )).scalar_one_or_none()
    if kb is None:
        raise AppError(404, ErrorCode.NOT_FOUND, "KnowledgeBase not found")

    initial_map = await _load_doc_snapshots_batch(kb_id, ordered_ids)

    async def _multi_stream():
        last_sent: dict[str, dict[str, Any]] = {}
        deleted_ids: set[str] = set()
        active_ids: set[str] = set()

        for did in ordered_ids:
            snap = initial_map.get(did)
            if snap is None:
                deleted_ids.add(did)
                yield _sse_frame("deleted", {"doc_id": did, "kb_id": kb_id})
            else:
                last_sent[did] = snap
                yield _sse_frame("status", snap)
                if not _is_terminal(snap, wait_vision=wait_vision):
                    active_ids.add(did)

        if not active_ids:
            yield _sse_frame("done", _kb_done_payload(kb_id, ordered_ids, last_sent, deleted_ids))
            return

        deadline = time.monotonic() + max_seconds
        last_keepalive = time.monotonic()

        async for changed_id in wait_for_docs_wakeups(
            sorted(active_ids), poll_fallback_seconds=2.0,
        ):
            if await request.is_disconnected():
                break
            now = time.monotonic()
            if now >= deadline:
                yield _sse_frame("timeout", _kb_done_payload(kb_id, ordered_ids, last_sent, deleted_ids))
                break

            if changed_id is not None:
                if changed_id not in active_ids:
                    continue
                check_ids = [changed_id]
            else:
                check_ids = [did for did in ordered_ids if did in active_ids]

            refreshed = await _load_doc_snapshots_batch(kb_id, check_ids)
            emitted = False
            for did in check_ids:
                snap = refreshed.get(did)
                if snap is None:
                    active_ids.discard(did)
                    last_sent.pop(did, None)
                    deleted_ids.add(did)
                    yield _sse_frame("deleted", {"doc_id": did, "kb_id": kb_id})
                    emitted = True
                    continue
                if snap != last_sent.get(did):
                    last_sent[did] = snap
                    yield _sse_frame("status", snap)
                    emitted = True
                    if _is_terminal(snap, wait_vision=wait_vision):
                        active_ids.discard(did)

            if not active_ids:
                yield _sse_frame("done", _kb_done_payload(kb_id, ordered_ids, last_sent, deleted_ids))
                break

            if emitted:
                last_keepalive = now
            elif now - last_keepalive >= _KEEPALIVE_INTERVAL:
                yield ": keepalive\n\n"
                last_keepalive = now

    return StreamingResponse(
        _multi_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
