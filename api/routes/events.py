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
from db.models import Document, DocumentImage
from infra.events import wait_for_doc_wakeups
from parsers.postprocess import compute_vision_status, summarize_images

router = APIRouter(prefix="/knowledgebases")

_TERMINAL_VISION_STATUSES = frozenset({"completed", "partial", "failed", "none", "skipped"})
_KEEPALIVE_INTERVAL = 15.0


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
