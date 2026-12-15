"""Unit tests for:
  1. SSE real-time document progress stream (GET .../documents/{id}/events)
  2. Multimodal image reference enrichment in POST .../query sources
  3. FILE_CORRUPTED (1215) for corrupt PDF/OOXML & LINK_FORBIDDEN (1506) for 403 URLs
"""
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from api.errors import ErrorCode
from db.models import Document, DocumentImage
from parsers.base import LinkForbiddenError, ParseResult
from vectorstore.base import SearchResult


@pytest.mark.asyncio
async def test_sse_events_emits_initial_and_closes_when_already_terminal(client):
    snap = {
        "doc_id": "doc-1",
        "kb_id": "kb-1",
        "status": "completed",
        "index_status": "completed",
        "image_status": "completed",
        "vision_status": "completed",
        "vision_progress": {"total": 2, "completed": 2, "pending": 0, "failed": 0, "skipped": 0},
        "page_count": 3,
        "error_msg": "",
        "error_code": None,
        "retryable": None,
        "suggested_action": None,
    }
    with patch("api.routes.events._load_doc_snapshot", new=AsyncMock(return_value=snap)):
        resp = await client.get("/v1/knowledgebases/kb-1/documents/doc-1/events")

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")
    assert "event: status" in resp.text
    assert "event: done" in resp.text
    assert '"vision_status": "completed"' in resp.text


@pytest.mark.asyncio
async def test_sse_events_streams_transitions_until_done(client):
    snaps = [
        {
            "doc_id": "doc-1", "kb_id": "kb-1", "status": "parsing",
            "index_status": "pending", "image_status": "pending",
            "vision_status": "pending",
            "vision_progress": {"total": 0, "completed": 0, "pending": 0, "failed": 0, "skipped": 0},
            "page_count": None, "error_msg": "", "error_code": None,
            "retryable": None, "suggested_action": None,
        },
        {
            "doc_id": "doc-1", "kb_id": "kb-1", "status": "completed",
            "index_status": "completed", "image_status": "completed",
            "vision_status": "pending",
            "vision_progress": {"total": 2, "completed": 1, "pending": 1, "failed": 0, "skipped": 0},
            "page_count": 2, "error_msg": "", "error_code": None,
            "retryable": None, "suggested_action": None,
        },
        {
            "doc_id": "doc-1", "kb_id": "kb-1", "status": "completed",
            "index_status": "completed", "image_status": "completed",
            "vision_status": "completed",
            "vision_progress": {"total": 2, "completed": 2, "pending": 0, "failed": 0, "skipped": 0},
            "page_count": 2, "error_msg": "", "error_code": None,
            "retryable": None, "suggested_action": None,
        },
    ]

    async def _fake_wakeups(_doc_id, **_kw):
        yield "pubsub"
        yield "pubsub"

    with (
        patch("api.routes.events._load_doc_snapshot", new=AsyncMock(side_effect=snaps)),
        patch("api.routes.events.wait_for_doc_wakeups", side_effect=_fake_wakeups),
    ):
        resp = await client.get("/v1/knowledgebases/kb-1/documents/doc-1/events?wait_vision=true")

    assert resp.status_code == 200
    events = []
    for block in resp.text.strip().split("\n\n"):
        lines = block.strip().splitlines()
        ev = lines[0].replace("event: ", "")
        data = json.loads(lines[1].replace("data: ", ""))
        events.append((ev, data["status"], data["vision_status"], data["vision_progress"]["completed"]))
    assert events == [
        ("status", "parsing", "pending", 0),
        ("status", "completed", "pending", 1),
        ("status", "completed", "completed", 2),
        ("done", "completed", "completed", 2),
    ]


@pytest.mark.asyncio
async def test_sse_events_returns_404_when_doc_missing(client):
    with patch("api.routes.events._load_doc_snapshot", new=AsyncMock(return_value=None)):
        resp = await client.get("/v1/knowledgebases/kb-1/documents/missing/events")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_query_enriches_multimodal_image_sources(client, monkeypatch):
    from config import get_settings
    monkeypatch.setattr(get_settings(), "enable_indexing", True)

    text_res = SearchResult(chunk_id="c-text", content="Revenue grew 45%.", score=0.88, doc_id="doc-1", parent_id=None)
    img_res = SearchResult(
        chunk_id="doc-1:img:0",
        content="[Image 0 | chart] Q4 Revenue bar chart",
        score=0.91,
        doc_id="doc-1",
        parent_id="image://0",
    )

    fake_ctx = MagicMock()
    fake_ctx.answer = "Revenue grew 45% [1][2]."
    fake_ctx.final_results = [img_res, text_res]
    fake_ctx.sources = [
        {"chunk_id": "doc-1:img:0", "content": img_res.content, "score": 0.91, "doc_id": "doc-1"},
        {"chunk_id": "c-text", "content": text_res.content, "score": 0.88, "doc_id": "doc-1"},
    ]

    fake_pipeline = MagicMock()
    fake_pipeline.steps = []
    fake_pipeline.run = AsyncMock(return_value=fake_ctx)

    img_row = DocumentImage(
        id="img-uuid-0",
        doc_id="doc-1",
        kb_id="kb-1",
        image_index=0,
        filename="chart.png",
        storage_key="images/kb-1/doc-1/chart.png",
        width=800,
        height=500,
        category="chart",
        vision_status="completed",
    )

    with (
        patch("api.routes.query.PgVectorStore.create", new=AsyncMock(return_value=MagicMock())),
        patch("api.routes.query.get_embedder", return_value=MagicMock()),
        patch("api.routes.query.build_default_pipeline", return_value=fake_pipeline),
        patch("db.base.get_session") as mock_sess,
    ):
        session = AsyncMock()
        r_imgs = MagicMock()
        r_imgs.scalars.return_value.all.return_value = [img_row]
        session.execute = AsyncMock(return_value=r_imgs)
        mock_sess.return_value.__aenter__.return_value = session

        resp = await client.post(
            "/v1/knowledgebases/kb-1/query",
            json={"query": "Q4 revenue"},
        )

    assert resp.status_code == 200, resp.text
    sources = resp.json()["sources"]
    assert len(sources) == 2
    assert sources[0]["chunk_type"] == "image"
    assert sources[0]["image_id"] == "img-uuid-0"
    assert sources[0]["image_index"] == 0
    assert sources[0]["category"] == "chart"
    assert sources[0]["stable_url"] == "/v1/knowledgebases/kb-1/documents/doc-1/images/img-uuid-0"
    assert sources[1]["chunk_type"] == "text"
    assert "image_id" not in sources[1]


@pytest.mark.asyncio
async def test_corrupt_pdf_and_pptx_classified_as_file_corrupted_1215():
    from api.pdf_inspect import is_pdf_corrupted
    from worker.handlers import _is_corrupt_source_file, handle_parse_document

    assert is_pdf_corrupted(b"%PDF-1.4\ncorrupt-garbage-no-xref") is True
    assert _is_corrupt_source_file(b"not-a-zip-file", "broken.pptx") is True
    assert _is_corrupt_source_file(b"PK\x03\x04corrupt-zip", "broken.docx") is True

    corrupt_doc = Document(
        id="doc-bad", kb_id="kb-1", title="broken.pdf", source="broken.pdf",
        storage_key="upload_files/kb-1/doc-bad/broken.pdf", status="queued",
        kind="document",
    )
    mock_parser = MagicMock()
    mock_parser.parse = AsyncMock(return_value=ParseResult(content="", title="broken"))
    updates: list[dict] = []

    with (
        patch("worker.handlers.get_session") as mock_sess,
        patch("worker.handlers.get_storage", return_value=AsyncMock(get=AsyncMock(return_value=b"%PDF-1.4\ngarbage"))),
        patch("worker.handlers.registry") as mock_reg,
        patch("worker.handlers.update_doc", new=AsyncMock(side_effect=lambda _d, **kw: updates.append(kw))),
    ):
        session = AsyncMock()
        r = MagicMock()
        r.scalar_one_or_none.return_value = corrupt_doc
        session.execute = AsyncMock(return_value=r)
        mock_sess.return_value.__aenter__.return_value = session

        mock_reg.fallback_chain.return_value = ["pdfium"]
        mock_reg.get_by_engine.return_value = mock_parser

        await handle_parse_document({
            "doc_id": "doc-bad",
            "kb_id": "kb-1",
            "storage_key": "upload_files/kb-1/doc-bad/broken.pdf",
            "source": "broken.pdf",
            "filename": "broken.pdf",
            "selected_engine": "pdfium",
        })

    final = updates[-1]
    assert final["status"] == "failed"
    assert final["error_code"] == ErrorCode.FILE_CORRUPTED
    assert final["error_type"] == "file_corrupted"


def test_link_forbidden_error_carries_1506():
    from worker.handlers import _parse_error_code

    err = LinkForbiddenError("HTTP 403 Forbidden at https://example.com/private")
    assert err.error_code == ErrorCode.LINK_FORBIDDEN
    assert _parse_error_code(err, is_url=True) == ErrorCode.LINK_FORBIDDEN


def test_events_redis_url_unwraps_secret_str(monkeypatch):
    from pydantic import SecretStr
    from config import get_settings
    from infra.events import _redis_url

    monkeypatch.setattr(get_settings(), "redis_url", SecretStr(" redis://redis:6379/0 "))
    assert _redis_url() == "redis://redis:6379/0"
