"""POST /documents/{id}/reparse: re-run parse in place, keeping doc_id.

Pins down:
  * old parse output (chunks, image objects, image rows) is dropped
    before the new parse_document task is enqueued;
  * the engine is picked from the stored object's filename, not from
    ``doc.title`` (parsers overwrite the title, losing the extension);
  * a doc that is still being processed is refused with nothing deleted.
"""
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.sql.dml import Delete

from db.models import Document
from parsers.registry import registry


def _fake_doc(**overrides) -> MagicMock:
    doc = MagicMock(spec=Document)
    doc.id = "doc-1"
    doc.kb_id = "kb-x"
    doc.kind = "document"
    doc.title = "春季产品手册"  # parser-assigned title, no extension
    doc.source = "manual.pdf"
    doc.storage_key = "upload_files/kb-x/doc-1/manual.pdf"
    doc.parse_engine = "pdfium"
    doc.chunk_count = 3
    doc.status = "completed"
    doc.index_status = "skipped"
    doc.image_status = "none"
    doc.error_msg = ""
    doc.error_code = None
    doc.created_at = datetime(2026, 12, 2, 9, 30, 0)
    doc.edited_storage_key = None
    doc.edited_revision = 0
    doc.edited_at = None
    for k, v in overrides.items():
        setattr(doc, k, v)
    return doc


async def _reparse(client, doc, *, task_in_flight=False):
    storage = AsyncMock()
    store = AsyncMock()
    session = AsyncMock()
    result = MagicMock()
    result.scalar_one_or_none.return_value = doc
    session.execute = AsyncMock(return_value=result)
    session.scalar = AsyncMock(return_value=task_in_flight)
    with (
        patch("api.routes.documents.get_session") as mock_sess,
        patch("api.routes.documents.get_storage", return_value=storage),
        patch("api.routes.documents.PgVectorStore") as mock_store,
        patch("worker.queue.enqueue_in_session") as mock_enqueue,
    ):
        mock_sess.return_value.__aenter__.return_value = session
        store_ctx = AsyncMock()
        store_ctx.__aenter__ = AsyncMock(return_value=store)
        store_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_store.create = AsyncMock(return_value=store_ctx)
        resp = await client.post("/v1/knowledgebases/kb-x/documents/doc-1/reparse")
    return resp, storage, store, session, mock_enqueue


@pytest.mark.asyncio
async def test_reparse_clears_old_output_and_enqueues(client):
    doc = _fake_doc()
    resp, storage, store, session, mock_enqueue = await _reparse(client, doc)

    assert resp.status_code == 202, resp.text
    assert resp.json()["id"] == "doc-1"
    assert resp.json()["status"] == "queued"

    store.delete_by_doc.assert_awaited_once_with("doc-1")
    storage.delete_prefix.assert_awaited_once_with("images/kb-x/doc-1/")
    assert any(isinstance(c.args[0], Delete) for c in session.execute.await_args_list)
    session.commit.assert_awaited_once()

    _, task_type, payload = mock_enqueue.call_args.args
    expected_engine = registry.auto_select(filename="manual.pdf")
    assert task_type == "parse_document"
    assert payload == {
        "doc_id": "doc-1", "kb_id": "kb-x",
        "storage_key": "upload_files/kb-x/doc-1/manual.pdf",
        "source": "manual.pdf",
        "filename": "manual.pdf", "selected_engine": expected_engine,
    }
    assert doc.parse_engine == expected_engine
    assert (doc.image_status, doc.index_status, doc.chunk_count) == ("pending", "pending", 0)


@pytest.mark.asyncio
async def test_reparse_url_doc_selects_engine_from_url(client):
    doc = _fake_doc(storage_key=None, source="https://example.test/post")
    resp, *_, mock_enqueue = await _reparse(client, doc)

    assert resp.status_code == 202, resp.text
    payload = mock_enqueue.call_args.args[2]
    assert payload["filename"] == ""
    assert payload["selected_engine"] == registry.auto_select(url="https://example.test/post")


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["queued", "parsing", "indexing"])
async def test_reparse_refuses_while_processing(client, status):
    resp, storage, store, _, mock_enqueue = await _reparse(client, _fake_doc(status=status))

    assert resp.status_code == 409, resp.text
    assert resp.json()["error_code"] == 1206  # INGEST_BUSY
    storage.delete_prefix.assert_not_awaited()
    store.delete_by_doc.assert_not_awaited()
    mock_enqueue.assert_not_called()


@pytest.mark.asyncio
async def test_reparse_refuses_with_task_in_flight(client):
    """Doc says completed but image analysis is still running for it."""
    resp, storage, _, _, mock_enqueue = await _reparse(client, _fake_doc(), task_in_flight=True)

    assert resp.status_code == 409, resp.text
    storage.delete_prefix.assert_not_awaited()
    mock_enqueue.assert_not_called()


@pytest.mark.asyncio
async def test_reparse_rejects_site_capture(client):
    resp, storage, *_ = await _reparse(client, _fake_doc(kind="site_capture"))

    assert resp.status_code == 400, resp.text
    storage.delete_prefix.assert_not_awaited()


@pytest.mark.asyncio
async def test_reparse_missing_doc(client):
    resp, *_ = await _reparse(client, None)

    assert resp.status_code == 404, resp.text
    assert resp.json()["error_code"] == 1301
