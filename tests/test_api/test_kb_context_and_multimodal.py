"""Unit tests for KB-level multi-document context packing, ASR timestamped
sections, multimodal image chunk indexing, and wired PARSE_TIMEOUT /
SCANNED_NEEDS_OCR error codes.
"""
import asyncio
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from api.errors import ErrorCode
from db.models import Document, DocumentImage, KnowledgeBase
from parsers.base import ParseResult
from parsers.postprocess import extract_sections, pack_context, pack_kb_context


def _make_doc(
    doc_id: str,
    *,
    title: str = "Doc",
    content: str = "# Heading\n\nBody text.",
    source: str = "doc.md",
    storage_key: str | None = "upload_files/kb-1/d/doc.md",
    index_status: str = "completed",
    image_status: str = "none",
    page_count: int | None = None,
) -> Document:
    d = Document(
        id=doc_id,
        kb_id="kb-1",
        title=title,
        source=source,
        storage_key=storage_key,
        content=content,
        chunk_count=3,
        status="completed",
        index_status=index_status,
        image_status=image_status,
        page_count=page_count,
        kind="document",
    )
    d.created_at = datetime(2026, 12, 14, 10, 0, 0)
    return d


def _make_img(
    doc_id: str,
    idx: int,
    *,
    w: int = 800,
    h: int = 500,
    category: str = "chart",
    description: str = "Quarterly revenue chart",
    verbatim_text: str = "Q4: $14.5M",
    section_title: str = "Revenue",
    vision_status: str = "completed",
) -> DocumentImage:
    return DocumentImage(
        id=f"img-{doc_id}-{idx}",
        doc_id=doc_id,
        kb_id="kb-1",
        image_index=idx,
        filename=f"fig_{idx}.png",
        storage_key=f"images/kb-1/{doc_id}/fig_{idx}.png",
        width=w,
        height=h,
        description=description,
        category=category,
        verbatim_text=verbatim_text,
        section_title=section_title,
        vision_status=vision_status,
    )


def test_extract_sections_groups_asr_timestamped_transcript():
    md = (
        "# Weekly Podcast Episode 12\n\n"
        "[00:00] Welcome back to the show everyone.\n\n"
        "[00:25] Today we discuss AI inference hardware trends.\n\n"
        "[01:40] Let's dive into latency benchmarks for 2026.\n\n"
        "[02:10] Throughput increased 3.4x while power dropped 40%.\n\n"
        "[03:30] Closing thoughts and next week's preview.\n"
    )
    sections = extract_sections(md)
    # H1 title header + 3 time-windowed segments (00:00-00:25, 01:40-02:10, 03:30)
    timed = [s for s in sections if s["level"] == 2 and s["start_seconds"] is not None]
    assert len(timed) == 3
    assert timed[0]["start_seconds"] == 0
    assert timed[0]["end_seconds"] == 25
    assert timed[0]["title"] == "00:00 - 00:25"
    assert timed[1]["start_seconds"] == 100
    assert timed[1]["end_seconds"] == 130
    assert timed[2]["start_seconds"] == 210
    assert "3.4x" in timed[1]["text"]


def test_pack_context_boosts_section_via_multimodal_image_chunk_parent_id():
    deck = "\n\n".join(
        f"## Slide {i}: Generic Overview {i}\n\n"
        + (f"Standard commentary paragraph {i} covering baseline operational details. " * 4)
        + f"\n\n![](image://{i - 1})"
        for i in range(1, 15)
    )
    imgs = [
        {"index": i - 1, "width": 800, "height": 600, "category": "chart", "vision_status": "completed"}
        for i in range(1, 15)
    ]
    # Query doesn't appear lexically in Slide 9 text at all, ONLY retrieved via
    # a multimodal image chunk pointing to parent_id="image://8"!
    packed = pack_context(
        deck,
        max_chars=900,
        query="semantic retrieval query",
        images=imgs,
        retrieved_chunks=[{"content": "[Image 8 | chart] Revenue jump", "score": 0.92, "parent_id": "image://8"}],
    )
    assert packed["strategy"] == "query_sections"
    assert "Slide 9:" in packed["content"]
    assert 8 in [im["index"] for im in packed["images"]]


def test_pack_kb_context_query_and_balanced_multi_doc_digest():
    huge_doc = {
        "doc_id": "d-huge",
        "title": "Mega Industry Report",
        "source": "mega.pdf",
        "source_type": "file",
        "content": "# Mega Industry Report\n\n" + "\n\n".join(
            f"## Chapter {i}\n\n" + (f"Industry background paragraph {i} with 15% steady baseline. " * 25)
            for i in range(1, 12)
        ),
        "images": [
            {"index": 0, "width": 800, "height": 500, "category": "chart", "vision_status": "completed"},
            {"index": 1, "width": 300, "height": 300, "category": "qrcode", "vision_status": "completed"},
        ],
    }
    focused_doc = {
        "doc_id": "d-focus",
        "title": "Quantum Error Correction Brief",
        "source": "qec.md",
        "source_type": "file",
        "content": (
            "# Quantum Error Correction Brief\n\n"
            "## Surface Code Breakthrough\n\n"
            "Logical error rate fell 78.4% using 120 physical qubits.\n\n"
            "![](image://0)\n"
        ),
        "images": [
            {
                "index": 0, "width": 900, "height": 600, "category": "diagram",
                "description": "Surface code lattice reducing logical error rate 78.4%",
                "verbatim_text": "78.4% error drop",
                "vision_status": "completed",
            },
        ],
    }

    # 1. No-query multi_doc_digest: huge doc must NOT crowd out focused_doc,
    # AND water-filling redistributes focused_doc's unused share back to huge_doc
    # so we utilize >80% of the caller's 3000-char budget instead of wasting it!
    digest = pack_kb_context([huge_doc, focused_doc], max_chars=3000, query=None, exclude_decorative=True)
    assert digest["strategy"] == "multi_doc_digest"
    assert 2400 <= digest["returned_chars"] <= 3000
    assert digest["included_doc_count"] == 2
    assert "Mega Industry Report" in digest["content"]
    assert "Quantum Error Correction Brief" in digest["content"]
    # QR code from huge_doc must be excluded
    assert not any(im.get("category") == "qrcode" for im in digest["images"])

    # 2. Query targeting focused_doc ranks focused_doc #1
    q_pack = pack_kb_context(
        [huge_doc, focused_doc],
        max_chars=2500,
        query="surface code logical error rate",
        exclude_decorative=True,
    )
    assert q_pack["strategy"] in ("full", "query_docs")
    assert q_pack["documents"][0]["doc_id"] == "d-focus"
    assert "78.4%" in q_pack["content"]
    assert any(im["doc_id"] == "d-focus" and im["index"] == 0 for im in q_pack["images"])


@pytest.mark.asyncio
async def test_kb_context_endpoint_batches_images_and_hydrates_stable_urls(client):
    kb = MagicMock(spec=KnowledgeBase)
    kb.id = "kb-1"
    d1 = _make_doc("doc-1", title="Deck A", content="# Deck A\n\n## Slide 1\n\nRevenue $14.5M.\n\n![](image://0)")
    d2 = _make_doc("doc-2", title="Note B", content="# Note B\n\nSummary conclusions for 2026.")
    img1 = _make_img("doc-1", 0, category="chart")
    qr1 = _make_img("doc-1", 1, w=250, h=250, category="qrcode")

    mock_storage = AsyncMock()
    mock_storage.presign_url = AsyncMock(side_effect=lambda key: f"https://s3.test/{key}")

    with (
        patch("api.routes.knowledgebase.get_session") as mock_sess,
        patch("api.routes.images.get_storage", return_value=mock_storage),
    ):
        s1 = AsyncMock()
        r_kb = MagicMock()
        r_kb.scalar_one_or_none.return_value = kb
        r_docs = MagicMock()
        r_docs.scalars.return_value.all.return_value = [d2, d1]
        s1.execute = AsyncMock(side_effect=[r_kb, r_docs])

        s2 = AsyncMock()
        r_imgs = MagicMock()
        r_imgs.scalars.return_value.all.return_value = [img1, qr1]
        s2.execute = AsyncMock(return_value=r_imgs)

        sessions = [s1, s2]

        def _next_sess():
            cm = AsyncMock()
            cm.__aenter__ = AsyncMock(return_value=sessions.pop(0))
            cm.__aexit__ = AsyncMock(return_value=False)
            return cm

        mock_sess.side_effect = _next_sess

        resp = await client.post(
            "/v1/knowledgebases/kb-1/context",
            json={"max_chars": 8000, "doc_ids": ["doc-1", "doc-2"], "exclude_decorative": True},
        )

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["kb_id"] == "kb-1"
    assert body["strategy"] == "full"
    # Caller doc_ids ordering preserved when no query
    assert [d["doc_id"] for d in body["documents"]] == ["doc-1", "doc-2"]
    # Decorative QR filtered out; surviving chart carries doc_id + stable_url
    assert len(body["images"]) == 1
    assert body["images"][0]["doc_id"] == "doc-1"
    assert body["images"][0]["stable_url"] == "/v1/knowledgebases/kb-1/documents/doc-1/images/img-doc-1-0"


@pytest.mark.asyncio
async def test_index_document_images_upserts_usable_and_skips_decorative(monkeypatch):
    from config import get_settings
    from worker.handlers import _index_document_images

    monkeypatch.setattr(get_settings(), "enable_indexing", True)

    chart = _make_img("doc-1", 0, category="chart", description="Revenue rose 45%", verbatim_text="2025: $14.5M")
    qr = _make_img("doc-1", 1, w=250, h=250, category="qrcode", description="WeChat QR code")

    mock_embedder = AsyncMock()
    mock_embedder.embed_batch = AsyncMock(return_value=[[0.1, 0.2, 0.3]])
    mock_store = AsyncMock()
    mock_store.__aenter__ = AsyncMock(return_value=mock_store)
    mock_store.__aexit__ = AsyncMock(return_value=False)
    mock_store.delete_image_chunks = AsyncMock()
    mock_store.upsert = AsyncMock()

    with (
        patch("worker.handlers.get_session") as mock_sess,
        patch("worker.handlers.get_embedder", return_value=mock_embedder),
        patch("worker.handlers.PgVectorStore.create", return_value=mock_store),
    ):
        session = AsyncMock()
        r_doc = MagicMock()
        r_doc.first.return_value = ("completed",)
        r_imgs = MagicMock()
        r_imgs.scalars.return_value.all.return_value = [chart, qr]
        session.execute = AsyncMock(side_effect=[r_doc, r_imgs])
        mock_sess.return_value.__aenter__.return_value = session

        count = await _index_document_images("doc-1", "kb-1")

    assert count == 1
    mock_store.delete_image_chunks.assert_awaited_once_with("doc-1")
    upserted = mock_store.upsert.call_args.args[0]
    assert len(upserted) == 1
    assert upserted[0].id == "doc-1:img:0"
    assert upserted[0].parent_id == "image://0"
    assert "Revenue rose 45%" in upserted[0].content
    assert "2025: $14.5M" in upserted[0].content


@pytest.mark.asyncio
async def test_parse_timeout_and_scanned_pdf_error_codes():
    from worker.handlers import _parse_error_code, handle_parse_document

    assert _parse_error_code(asyncio.TimeoutError(), is_url=False) == ErrorCode.PARSE_TIMEOUT
    assert _parse_error_code(asyncio.TimeoutError(), is_url=True) == ErrorCode.LINK_FETCH_TIMEOUT

    scanned_doc = _make_doc(
        "doc-scan",
        title="scanned.pdf",
        content="",
        source="scanned.pdf",
        storage_key="upload_files/kb-1/doc-scan/scanned.pdf",
        page_count=5,
    )
    scanned_doc.status = "queued"

    mock_parser = MagicMock()
    mock_parser.parse = AsyncMock(return_value=ParseResult(content="", title="scanned", page_count=5))
    updates: list[dict] = []

    # Build a structurally valid 1-page PDF with NO text stream (real scanned PDF shape).
    import pypdfium2 as pdfium
    import io as _io
    _pdf = pdfium.PdfDocument.new()
    _pdf.new_page(612, 792)
    _pdf_buf = _io.BytesIO()
    _pdf.save(_pdf_buf)
    _pdf.close()
    valid_blank_pdf = _pdf_buf.getvalue()

    with (
        patch("worker.handlers.get_session") as mock_sess,
        patch("worker.handlers.get_storage", return_value=AsyncMock(get=AsyncMock(return_value=valid_blank_pdf))),
        patch("worker.handlers.registry") as mock_reg,
        patch("worker.handlers.update_doc", new=AsyncMock(side_effect=lambda _d, **kw: updates.append(kw))),
    ):
        session = AsyncMock()
        r = MagicMock()
        r.scalar_one_or_none.return_value = scanned_doc
        session.execute = AsyncMock(return_value=r)
        mock_sess.return_value.__aenter__.return_value = session

        mock_reg.fallback_chain.return_value = ["pdfium"]
        mock_reg.get_by_engine.return_value = mock_parser

        await handle_parse_document({
            "doc_id": "doc-scan",
            "kb_id": "kb-1",
            "storage_key": "upload_files/kb-1/doc-scan/scanned.pdf",
            "source": "scanned.pdf",
            "filename": "scanned.pdf",
            "selected_engine": "pdfium",
        })

    final = updates[-1]
    assert final["status"] == "failed"
    assert final["error_code"] == ErrorCode.SCANNED_NEEDS_OCR
    assert final["error_type"] == "scanned_needs_ocr"
