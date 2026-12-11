"""Tests for workflow-entry API upgrades:
- Lightweight polling (include_content=false), inline source_url, plain_text view
- Structured sections IR (/structure) and budget-aware context packing (/context)
- Staged ingest profiles (metadata_only / fast) & on-demand /enrich
- Decorative image filtering & visual metadata on /images
- Encrypted PDF upload rejection (1214 FILE_ENCRYPTED)
- KB deletion cleaning edits/ and captures/ S3 prefixes
- Worker task lock lease renewal (extend_lock)
"""
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from db.models import Document, DocumentImage, KnowledgeBase, Task


def _make_doc(**overrides):
    doc = MagicMock(spec=Document)
    doc.id = overrides.get("id", "doc-1")
    doc.kb_id = overrides.get("kb_id", "kb-1")
    doc.title = overrides.get("title", "Demo Deck")
    doc.source = overrides.get("source", "deck.pptx")
    doc.storage_key = overrides.get("storage_key", "upload_files/kb-1/doc-1/deck.pptx")
    doc.parse_engine = overrides.get("parse_engine", "pptx-native")
    doc.chunk_count = overrides.get("chunk_count", 0)
    doc.status = overrides.get("status", "completed")
    doc.index_status = overrides.get("index_status", "skipped")
    doc.image_status = overrides.get("image_status", "completed")
    doc.error_msg = overrides.get("error_msg", "")
    doc.error_code = overrides.get("error_code", None)
    doc.page_count = overrides.get("page_count", 5)
    doc.language = overrides.get("language", "ja-JP")
    doc.processing_profile = overrides.get("processing_profile", "fast")
    doc.edited_storage_key = overrides.get("edited_storage_key", None)
    doc.edited_revision = overrides.get("edited_revision", 0)
    doc.edited_at = overrides.get("edited_at", None)
    doc.created_at = overrides.get("created_at", datetime(2026, 12, 10, 12, 0, 0))
    doc.content = overrides.get(
        "content",
        "# Demo Deck\n\n## Slide 1: Overview\n\nRevenue grew 40% in 2026.\n\n![](image://0)\n\n### Notes\n\nHighlight the 40% jump.",
    )
    doc.images = overrides.get("images", [])
    return doc


def _make_img(idx: int, *, category: str = "chart", w: int = 1200, h: int = 800, vision_status: str = "completed"):
    img = MagicMock(spec=DocumentImage)
    img.id = f"img-{idx}"
    img.doc_id = "doc-1"
    img.kb_id = "kb-1"
    img.storage_key = f"images/kb-1/doc-1/img_{idx}.png"
    img.filename = f"img_{idx}.png"
    img.image_index = idx
    img.width = w
    img.height = h
    img.alt = ""
    img.context = ""
    img.section_title = "Slide 1: Overview"
    img.description = f"Image {idx} desc"
    img.category = category
    img.verbatim_text = "40% YoY" if category == "chart" else ""
    img.vision_status = vision_status
    img.page = 1
    return img


@pytest.mark.asyncio
async def test_get_document_lightweight_polling_and_inline_source_url(client):
    doc = _make_doc()
    mock_storage = AsyncMock()
    mock_storage.presign_url = AsyncMock(return_value="https://signed/deck.pptx")

    with (
        patch("api.routes.documents.get_session") as mock_sess,
        patch("api.routes.documents.get_storage", return_value=mock_storage),
    ):
        session = AsyncMock()
        r_doc = MagicMock()
        r_doc.scalar_one_or_none.return_value = doc
        r_imgs = MagicMock()
        r_imgs.all.return_value = [
            (0, 1200, 800, "chart", "completed"),
            (1, 300, 300, "qrcode", "pending"),
        ]
        session.execute = AsyncMock(side_effect=[r_doc, r_imgs])
        mock_sess.return_value.__aenter__.return_value = session

        resp = await client.get(
            "/v1/knowledgebases/kb-1/documents/doc-1?include_content=false&include_source_url=true"
        )

    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["content"] == ""
    assert body["outline"] == []
    assert body["doc_profile"] is None
    assert body["image_count"] == 2
    assert body["vision_status"] == "pending"
    assert body["vision_progress"] == {
        "total": 2, "completed": 1, "pending": 1, "failed": 0, "skipped": 0,
    }
    assert body["source_type"] == "file"
    assert body["source_url"] == "https://signed/deck.pptx"
    assert body["language"] == "ja-JP"
    assert body["processing_profile"] == "fast"


@pytest.mark.asyncio
async def test_get_document_images_excludes_decorative_when_requested(client):
    img_chart = _make_img(0, category="chart", w=1200, h=800)
    img_qr = _make_img(1, category="qrcode", w=300, h=300)
    img_strip = _make_img(2, category="unknown", w=1000, h=80)  # thin banner strip

    mock_storage = AsyncMock()
    mock_storage.presign_url = AsyncMock(return_value="https://signed/img.png")

    with (
        patch("api.routes.images.get_session") as mock_sess,
        patch("api.routes.images.get_storage", return_value=mock_storage),
    ):
        session = AsyncMock()
        r1 = MagicMock()
        r1.scalar_one_or_none.return_value = _make_doc()
        r2 = MagicMock()
        r2.scalars.return_value.all.return_value = [img_chart, img_qr, img_strip]
        session.execute = AsyncMock(side_effect=[r1, r2])
        mock_sess.return_value.__aenter__.return_value = session

        resp = await client.get(
            "/v1/knowledgebases/kb-1/documents/doc-1/images?exclude_decorative=true"
        )

    assert resp.status_code == 200
    imgs = resp.json()["images"]
    assert len(imgs) == 1
    assert imgs[0]["id"] == "img-0"
    assert imgs[0]["category"] == "chart"
    assert imgs[0]["type"] == "chart"
    assert imgs[0]["verbatim_text"] == "40% YoY"
    assert imgs[0]["orientation"] == "landscape"
    assert imgs[0]["is_decorative"] is False
    assert imgs[0]["stable_url"] == "/v1/knowledgebases/kb-1/documents/doc-1/images/img-0"


@pytest.mark.asyncio
async def test_get_document_structure_and_context_endpoints(client):
    doc = _make_doc()
    img_chart = _make_img(0, category="chart", w=1200, h=800)
    img_qr = _make_img(1, category="qrcode", w=300, h=300)

    mock_storage = AsyncMock()
    mock_storage.presign_url = AsyncMock(return_value="https://signed/img.png")

    # /structure
    with (
        patch("api.routes.documents.get_session") as mock_sess,
        patch("api.routes.images.get_storage", return_value=mock_storage),
    ):
        session = AsyncMock()
        r1 = MagicMock()
        r1.scalar_one_or_none.return_value = doc
        r2 = MagicMock()
        r2.scalars.return_value.all.return_value = [img_chart, img_qr]
        session.execute = AsyncMock(side_effect=[r1, r2])
        mock_sess.return_value.__aenter__.return_value = session

        resp = await client.get(
            "/v1/knowledgebases/kb-1/documents/doc-1/structure?exclude_decorative=true"
        )

    assert resp.status_code == 200, resp.text
    sbody = resp.json()
    assert sbody["doc_profile"]["has_speaker_notes"] is True
    assert sbody["doc_profile"]["image_summary"]["decorative"] == 1
    assert len(sbody["images"]) == 1
    slide = [s for s in sbody["sections"] if s["slide_number"] == 1][0]
    assert "Highlight the 40% jump." in slide["speaker_notes"]
    assert slide["image_indexes"] == [0]

    # /context
    with (
        patch("api.routes.documents.get_session") as mock_sess,
        patch("api.routes.images.get_storage", return_value=mock_storage),
    ):
        session = AsyncMock()
        r1 = MagicMock()
        r1.scalar_one_or_none.return_value = doc
        r2 = MagicMock()
        r2.scalars.return_value.all.return_value = [img_chart, img_qr]
        session.execute = AsyncMock(side_effect=[r1, r2])
        mock_sess.return_value.__aenter__.return_value = session

        resp2 = await client.post(
            "/v1/knowledgebases/kb-1/documents/doc-1/context",
            json={"max_chars": 8000, "exclude_decorative": True},
        )

    assert resp2.status_code == 200, resp2.text
    cbody = resp2.json()
    assert cbody["strategy"] == "full"
    assert cbody["truncated"] is False
    assert len(cbody["images"]) == 1


@pytest.mark.asyncio
async def test_ingest_metadata_only_skips_parse_queue_and_enrich_upgrades(client):
    added: list[object] = []

    with (
        patch("api.routes.documents._validate_kb", new=AsyncMock()),
        patch("api.routes.documents.get_storage") as mock_storage,
        patch("api.routes.documents.registry") as mock_registry,
        patch("api.routes.documents.get_session") as mock_sess,
        patch("api.pdf_inspect.count_pdf_pages", return_value=12),
    ):
        mock_storage.return_value = AsyncMock()
        mock_registry.auto_select.return_value = "paddle"

        session = AsyncMock()
        miss = MagicMock()
        miss.scalar_one_or_none.return_value = None
        session.execute = AsyncMock(return_value=miss)
        session.add = MagicMock(side_effect=lambda obj: added.append(obj))
        session.commit = AsyncMock()
        session.refresh = AsyncMock(
            side_effect=lambda obj: setattr(obj, "created_at", datetime(2026, 12, 10, 12, 0, 0))
        )
        mock_sess.return_value.__aenter__.return_value = session

        resp = await client.post(
            "/v1/knowledgebases/kb-1/documents/file?profile=metadata_only",
            headers={"X-Language": "ja-JP"},
            files={"file": ("slides.pdf", b"%PDF-1.4\nbody", "application/pdf")},
        )

    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["status"] == "completed"
    assert body["index_status"] == "skipped"
    assert body["image_status"] == "none"
    # No parse_document task enqueued!
    assert not any(isinstance(o, Task) for o in added)
    docs = [o for o in added if isinstance(o, Document)]
    assert len(docs) == 1
    assert docs[0].language == "ja-JP"
    assert docs[0].processing_profile == "metadata_only"

    # Now call /enrich to parse + run detailed vision later
    meta_doc = _make_doc(content="", status="completed", processing_profile="metadata_only")
    enrich_added: list[object] = []
    with patch("api.routes.documents.get_session") as mock_sess:
        session = AsyncMock()
        r = MagicMock()
        r.scalar_one_or_none.return_value = meta_doc
        session.execute = AsyncMock(return_value=r)
        session.add = MagicMock(side_effect=lambda obj: enrich_added.append(obj))
        session.commit = AsyncMock()
        mock_sess.return_value.__aenter__.return_value = session

        resp2 = await client.post(
            "/v1/knowledgebases/kb-1/documents/doc-1/enrich",
            json={"parse": True, "vision": "detailed", "language": "en-US"},
        )

    assert resp2.status_code == 202, resp2.text
    assert resp2.json()["enqueued"] == ["parse_document"]
    parse_tasks = [o for o in enrich_added if isinstance(o, Task) and o.task_type == "parse_document"]
    assert len(parse_tasks) == 1
    assert parse_tasks[0].payload["force"] is True
    assert parse_tasks[0].payload["language"] == "en-US"
    assert parse_tasks[0].payload["run_vision"] is True
    assert parse_tasks[0].payload["run_index"] is False
    assert parse_tasks[0].payload["vision_detail"] == "detailed"


@pytest.mark.asyncio
async def test_enrich_is_idempotent_while_queued_and_respects_vision_dim_gate(client, monkeypatch):
    from config import get_settings

    monkeypatch.setattr(get_settings(), "vision_base_url", "http://vision.local")

    # 1. Calling /enrich(parse=True) while already queued must not double-enqueue.
    queued_doc = _make_doc(content="", status="queued")
    added_q: list[object] = []
    with patch("api.routes.documents.get_session") as mock_sess:
        session = AsyncMock()
        r = MagicMock()
        r.scalar_one_or_none.return_value = queued_doc
        session.execute = AsyncMock(return_value=r)
        session.add = MagicMock(side_effect=lambda obj: added_q.append(obj))
        session.commit = AsyncMock()
        mock_sess.return_value.__aenter__.return_value = session

        resp = await client.post(
            "/v1/knowledgebases/kb-1/documents/doc-1/enrich",
            json={"parse": True, "vision": "detailed"},
        )
    assert resp.status_code == 202
    assert resp.json()["enqueued"] == []
    assert added_q == []

    # 2. Calling /enrich(vision="detailed") must keep tiny <200px icons skipped
    # and pass skip_cache=True (not force=True) so worker honors the dim gate.
    done_doc = _make_doc(status="completed")
    big_img = _make_img(0, w=800, h=600, vision_status="completed")
    tiny_img = _make_img(1, w=120, h=120, vision_status="skipped")
    added_v: list[object] = []
    with patch("api.routes.documents.get_session") as mock_sess:
        session = AsyncMock()
        r_doc = MagicMock()
        r_doc.scalar_one_or_none.return_value = done_doc
        r_imgs = MagicMock()
        r_imgs.scalars.return_value.all.return_value = [big_img, tiny_img]
        session.execute = AsyncMock(side_effect=[r_doc, r_imgs])
        session.add = MagicMock(side_effect=lambda obj: added_v.append(obj))
        session.commit = AsyncMock()
        mock_sess.return_value.__aenter__.return_value = session

        resp2 = await client.post(
            "/v1/knowledgebases/kb-1/documents/doc-1/enrich",
            json={"vision": "detailed"},
        )
    assert resp2.status_code == 202
    assert resp2.json()["enqueued"] == ["analyze_images"]
    assert big_img.vision_status == "pending"
    assert tiny_img.vision_status == "skipped"
    v_task = [o for o in added_v if isinstance(o, Task) and o.task_type == "analyze_images"][0]
    assert v_task.payload.get("skip_cache") is True
    assert "force" not in v_task.payload

    # 3. Calling /enrich(vision="detailed") a second time while big_img is
    # ALREADY pending must be idempotent (no duplicate analyze_images task).
    added_v2: list[object] = []
    with patch("api.routes.documents.get_session") as mock_sess:
        session = AsyncMock()
        r_doc = MagicMock()
        r_doc.scalar_one_or_none.return_value = done_doc
        r_imgs = MagicMock()
        r_imgs.scalars.return_value.all.return_value = [big_img, tiny_img]
        session.execute = AsyncMock(side_effect=[r_doc, r_imgs])
        session.add = MagicMock(side_effect=lambda obj: added_v2.append(obj))
        session.commit = AsyncMock()
        mock_sess.return_value.__aenter__.return_value = session

        resp3 = await client.post(
            "/v1/knowledgebases/kb-1/documents/doc-1/enrich",
            json={"vision": "detailed"},
        )
    assert resp3.status_code == 202
    assert resp3.json()["enqueued"] == []
    assert added_v2 == []

    # 4. Language-only switch with vision="standard" keeps pHash cache enabled
    # (skip_cache=False) because cache rows are already keyed by vision_language.
    big_img.vision_status = "completed"
    added_v3: list[object] = []
    with patch("api.routes.documents.get_session") as mock_sess:
        session = AsyncMock()
        r_doc = MagicMock()
        r_doc.scalar_one_or_none.return_value = done_doc
        r_imgs = MagicMock()
        r_imgs.scalars.return_value.all.return_value = [big_img, tiny_img]
        session.execute = AsyncMock(side_effect=[r_doc, r_imgs])
        session.add = MagicMock(side_effect=lambda obj: added_v3.append(obj))
        session.commit = AsyncMock()
        mock_sess.return_value.__aenter__.return_value = session

        resp4 = await client.post(
            "/v1/knowledgebases/kb-1/documents/doc-1/enrich",
            json={"vision": "standard", "language": "en-US"},
        )
    assert resp4.status_code == 202
    assert resp4.json()["enqueued"] == ["analyze_images"]
    v_task_lang = [o for o in added_v3 if isinstance(o, Task) and o.task_type == "analyze_images"][0]
    assert v_task_lang.payload.get("language") == "en-US"
    assert v_task_lang.payload.get("skip_cache") is False


@pytest.mark.asyncio
async def test_encrypted_pdf_rejected_with_1214(client):
    with (
        patch("api.routes.documents._validate_kb", new=AsyncMock()),
        patch("api.routes.documents.get_storage") as mock_storage,
        patch("api.routes.documents.registry") as mock_registry,
        patch("api.pdf_inspect.count_pdf_pages", return_value=None),
        patch("api.pdf_inspect.is_pdf_encrypted", return_value=True),
    ):
        mock_storage.return_value = AsyncMock()
        mock_registry.auto_select.return_value = "paddle"

        resp = await client.post(
            "/v1/knowledgebases/kb-1/documents/file",
            files={"file": ("secret.pdf", b"%PDF-1.4\nencrypted", "application/pdf")},
        )

    assert resp.status_code == 400
    assert resp.json()["code"] == 1214  # FILE_ENCRYPTED
    mock_storage.return_value.put.assert_not_called()


@pytest.mark.asyncio
async def test_delete_kb_cleans_all_s3_prefixes(client):
    mock_kb = MagicMock(spec=KnowledgeBase)
    mock_kb.id = "kb-del"
    mock_storage = AsyncMock()
    mock_store = AsyncMock()
    mock_store.__aenter__ = AsyncMock(return_value=mock_store)
    mock_store.__aexit__ = AsyncMock(return_value=False)

    with (
        patch("api.routes.knowledgebase.get_session") as mock_sess,
        patch("api.routes.knowledgebase.get_storage", return_value=mock_storage),
        patch("api.routes.knowledgebase.PgVectorStore.create", return_value=mock_store),
    ):
        session = AsyncMock()
        r = MagicMock()
        r.scalar_one_or_none.return_value = mock_kb
        session.execute = AsyncMock(return_value=r)
        session.delete = AsyncMock()
        session.commit = AsyncMock()
        mock_sess.return_value.__aenter__.return_value = session

        resp = await client.delete("/v1/knowledgebases/kb-del")

    assert resp.status_code == 204
    deleted_prefixes = {call.args[0] for call in mock_storage.delete_prefix.call_args_list}
    assert deleted_prefixes == {
        "upload_files/kb-del/",
        "images/kb-del/",
        "edits/kb-del/",
        "captures/kb-del/",
    }


@pytest.mark.asyncio
async def test_extend_lock_updates_running_task():
    from worker.queue import extend_lock

    session = AsyncMock()
    res = MagicMock()
    res.scalar_one_or_none.return_value = "task-1"
    session.execute = AsyncMock(return_value=res)
    session.commit = AsyncMock()

    with patch("worker.queue.get_session") as mock_gs:
        mock_gs.return_value.__aenter__.return_value = session
        ok = await extend_lock("task-1")

    assert ok is True
    session.commit.assert_called_once()


@pytest.mark.asyncio
async def test_download_and_store_images_rewrites_url_anchors_and_skips_when_filtered(monkeypatch):
    import io
    from PIL import Image
    from config import get_settings
    from worker.handlers import handle_download_and_store_images

    monkeypatch.setattr(get_settings(), "vision_base_url", "http://vision.local")

    big_buf = io.BytesIO()
    Image.new("RGB", (400, 300), color="navy").save(big_buf, format="PNG")
    tiny_buf = io.BytesIO()
    Image.new("RGB", (40, 40), color="gray").save(tiny_buf, format="PNG")

    doc = _make_doc(
        content=(
            "# Web Report\n\n"
            "![Chart](https://cdn.example.com/chart.png)\n\n"
            "![Pixel](https://cdn.example.com/pixel.png)\n"
        ),
        storage_key=None,
        source="https://example.com/article",
        language="ja-JP",
    )
    updates: list[dict] = []
    enqueued: list[tuple[str, dict]] = []

    async def _update(doc_id, **kw):
        updates.append(kw)

    async def _enqueue(task_type, payload, *_a, **_kw):
        enqueued.append((task_type, payload))

    with (
        patch("worker.handlers.load_doc", new=AsyncMock(return_value=doc)),
        patch("worker.handlers.update_doc", new=_update),
        patch("worker.queue.enqueue", new=_enqueue),
        patch(
            "parsers.url.download_images_for_url",
            new=AsyncMock(return_value={
                "https://cdn.example.com/chart.png": big_buf.getvalue(),
                "https://cdn.example.com/pixel.png": tiny_buf.getvalue(),
            }),
        ),
        patch("api.image_stream.stream_upload_and_store_refs", new=AsyncMock(return_value=1)),
    ):
        await handle_download_and_store_images({
            "kb_id": "kb-1",
            "doc_id": "doc-1",
            "source_url": "https://example.com/article",
            "image_urls": [
                "https://cdn.example.com/chart.png",
                "https://cdn.example.com/pixel.png",
            ],
        })

    assert len(updates) == 1
    assert updates[0]["image_status"] == "completed"
    assert "![Chart](image://0)" in updates[0]["content"]
    assert "pixel.png" not in updates[0]["content"]
    assert len(enqueued) == 1
    assert enqueued[0][0] == "analyze_images"
    assert enqueued[0][1]["language"] == "ja-JP"

    # When every downloaded image is < MIN_DIMENSION, mark image_status="none" and skip vision.
    updates2: list[dict] = []
    enqueued2: list[tuple[str, dict]] = []
    with (
        patch("worker.handlers.load_doc", new=AsyncMock(return_value=doc)),
        patch("worker.handlers.update_doc", new=AsyncMock(side_effect=lambda _d, **kw: updates2.append(kw))),
        patch("worker.queue.enqueue", new=AsyncMock(side_effect=lambda t, p, *a, **k: enqueued2.append((t, p)))),
        patch(
            "parsers.url.download_images_for_url",
            new=AsyncMock(return_value={"https://cdn.example.com/pixel.png": tiny_buf.getvalue()}),
        ),
    ):
        await handle_download_and_store_images({
            "kb_id": "kb-1",
            "doc_id": "doc-1",
            "source_url": "https://example.com/article",
            "image_urls": ["https://cdn.example.com/pixel.png"],
        })

    assert updates2[0]["image_status"] == "none"
    assert enqueued2 == []
