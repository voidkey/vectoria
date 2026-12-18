"""Unit tests for Iteration 4 enhancements:
  1. PgVectorStore transactional SET LOCAL hnsw.ef_search + doc_ids filtering + atomic replace.
  2. Worker task priority defaults + bounded async concurrency (WORKER_CONCURRENCY > 1).
  3. Markdown / section-aware contextual chunking (breadcrumbs, code fences, tables).
  4. /query doc_ids scoping end-to-end through RetrieveStep.
  5. prefer_edited across /structure, /context (single & KB), and edited reindex.
  6. KB-level multiplexed SSE stream (GET /{kb_id}/events?doc_ids=...).
"""
from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from db.models import Document, DocumentImage, KnowledgeBase, Task
from splitter.splitter import Splitter
from vectorstore.base import ChunkData, SearchResult
from vectorstore.pgvector import PgVectorStore


# ---------------------------------------------------------------------------
# 1. PgVectorStore: transaction-scoped SET LOCAL, doc_ids filter, atomic replace
# ---------------------------------------------------------------------------

def _make_fake_pool(fetch_rows=None):
    events: list[tuple] = []
    conn = MagicMock()

    @asynccontextmanager
    async def _tx():
        events.append(("tx_enter",))
        try:
            yield
        finally:
            events.append(("tx_exit",))

    async def _exec(sql, *args):
        events.append(("execute", sql.strip(), args))

    async def _execmany(sql, records):
        events.append(("executemany", sql.strip(), len(records)))

    async def _fetch(sql, *args):
        events.append(("fetch", sql.strip(), args))
        return fetch_rows or []

    conn.transaction = _tx
    conn.execute = _exec
    conn.executemany = _execmany
    conn.fetch = _fetch

    pool = MagicMock()

    @asynccontextmanager
    async def _acq():
        yield conn

    pool.acquire = _acq
    return pool, events


@pytest.mark.asyncio
async def test_pgvector_vector_search_wraps_set_local_in_transaction_and_filters_doc_ids():
    rows = [
        {"id": "c1", "content": "alpha", "doc_id": "d1", "parent_id": None, "score": 0.91},
    ]
    pool, events = _make_fake_pool(rows)
    store = PgVectorStore(pool, dimensions=3)

    res = await store.vector_search([0.1, 0.2, 0.3], "kb1", top_k=15, doc_ids=["d1", "d2"])
    assert len(res) == 1
    assert res[0].doc_id == "d1"

    kinds = [e[0] for e in events]
    assert kinds[0] == "tx_enter"
    assert kinds[-1] == "tx_exit"
    # SET LOCAL hnsw.ef_search = 60 must run inside the transaction before SELECT
    assert events[1][0] == "execute"
    assert "SET LOCAL hnsw.ef_search = 60" in events[1][1]
    fetch_ev = [e for e in events if e[0] == "fetch"][0]
    assert "doc_id = ANY($3::text[])" in fetch_ev[1]
    assert fetch_ev[2][2] == ["d1", "d2"]
    assert fetch_ev[2][3] == 15


@pytest.mark.asyncio
async def test_pgvector_empty_doc_ids_short_circuits():
    pool, events = _make_fake_pool()
    store = PgVectorStore(pool, dimensions=3)

    assert await store.vector_search([0.1, 0.2, 0.3], "kb1", top_k=5, doc_ids=[]) == []
    assert await store.keyword_search("hello", "kb1", top_k=5, doc_ids=[]) == []
    assert events == []


@pytest.mark.asyncio
async def test_pgvector_keyword_search_filters_doc_ids():
    rows = [
        {"id": "c2", "content": "营收增长", "doc_id": "d2", "parent_id": None, "score": 0.8},
    ]
    pool, events = _make_fake_pool(rows)
    store = PgVectorStore(pool, dimensions=3)

    res = await store.keyword_search("营收", "kb1", top_k=5, doc_ids=["d2"])
    assert len(res) == 1
    fetch_ev = [e for e in events if e[0] == "fetch"][0]
    assert "doc_id = ANY($3::text[])" in fetch_ev[1]
    assert fetch_ev[2][2] == ["d2"]


@pytest.mark.asyncio
async def test_pgvector_replace_doc_text_chunks_preserves_image_chunks():
    pool, events = _make_fake_pool()
    store = PgVectorStore(pool, dimensions=3)

    chunks = [
        ChunkData(id="c1", doc_id="d1", kb_id="kb1", content="new text", embedding=[0.1, 0.2, 0.3], chunk_index=0),
    ]
    await store.replace_doc_text_chunks("d1", chunks)

    kinds = [e[0] for e in events]
    assert kinds == ["tx_enter", "execute", "executemany", "tx_exit"]
    assert "NOT LIKE 'image://%'" in events[1][1]
    assert events[2][2] == 1


# ---------------------------------------------------------------------------
# 2. Worker priority defaults & bounded async concurrency
# ---------------------------------------------------------------------------

def test_default_task_priorities_order_interactive_above_background():
    from worker.queue import (
        PRIORITY_BACKGROUND,
        PRIORITY_INTERACTIVE,
        PRIORITY_NORMAL,
        default_priority,
    )

    assert default_priority("parse_document", {"processing_profile": "fast"}) == PRIORITY_INTERACTIVE
    assert default_priority("parse_document", {"force": True}) == PRIORITY_INTERACTIVE
    assert default_priority("parse_document", {"processing_profile": "full"}) == PRIORITY_NORMAL
    assert default_priority("analyze_images", {"skip_cache": True}) == PRIORITY_INTERACTIVE
    assert default_priority("analyze_images", {}) == PRIORITY_NORMAL
    assert default_priority("index_document", {}) == PRIORITY_BACKGROUND
    assert default_priority("capture_site", {}) == PRIORITY_BACKGROUND
    assert PRIORITY_INTERACTIVE > PRIORITY_NORMAL > PRIORITY_BACKGROUND


@pytest.mark.asyncio
async def test_worker_runner_executes_tasks_concurrently(monkeypatch):
    """When WORKER_CONCURRENCY > 1, multiple slow I/O tasks run in parallel."""
    from config import get_settings
    from worker.runner import run_worker

    settings = get_settings()
    monkeypatch.setattr(settings, "worker_concurrency", 3)
    monkeypatch.setattr(settings, "worker_rss_limit_bytes", 0)
    monkeypatch.setattr(settings, "worker_queues", "")

    tasks = [
        Task(id=f"tc-{i}", task_type="index_document", payload={"i": i}, status="running", attempts=1, max_attempts=3)
        for i in range(3)
    ]
    task_iter = iter(tasks)
    active = 0
    peak_active = 0

    async def _dequeue(_session, *, task_types=None):
        return next(task_iter, None)

    async def _slow_dispatch(_tt, _payload):
        nonlocal active, peak_active
        active += 1
        peak_active = max(peak_active, active)
        await asyncio.sleep(0.06)
        active -= 1

    with (
        patch("worker.runner.SessionLocal") as mock_sl,
        patch("worker.runner.dequeue", new=_dequeue),
        patch("worker.runner.dispatch", new=_slow_dispatch),
        patch("worker.runner.complete", new=AsyncMock()) as mock_complete,
    ):
        mock_sl.return_value.__aenter__.return_value = AsyncMock()
        processed = await run_worker(max_iterations=3)

    assert processed == 3
    assert mock_complete.call_count == 3
    assert peak_active >= 2, f"Expected concurrent execution (peak_active={peak_active})"


# ---------------------------------------------------------------------------
# 3. Markdown-aware contextual chunking
# ---------------------------------------------------------------------------

def test_splitter_markdown_breadcrumbs_and_code_fence_safety():
    md = (
        "# Annual Report\n\n"
        "## Financial Summary\n\n"
        "Revenue grew 42% YoY.\n\n"
        "```python\n"
        "# this comment must not become a heading\n"
        "def calc():\n"
        "    return 42\n"
        "```\n\n"
        "### Asia Pacific\n\n"
        "Japan led enterprise adoption with +68% ARR.\n"
    )
    splitter = Splitter(chunk_size=260, chunk_overlap=20)
    chunks = splitter.split(md)

    assert len(chunks) >= 2
    assert any("[Annual Report > Financial Summary]" in c.content for c in chunks)
    assert any("[Annual Report > Financial Summary > Asia Pacific]" in c.content for c in chunks)
    # Code comment must NOT appear as a heading breadcrumb
    assert not any("this comment must not become a heading]" in c.content for c in chunks)
    # Code fence stayed intact inside a single chunk
    code_chunks = [c for c in chunks if "def calc():" in c.content]
    assert len(code_chunks) == 1
    assert "```python" in code_chunks[0].content and "return 42" in code_chunks[0].content


def test_splitter_splits_large_table_repeating_header():
    header = "| Region | Revenue | Growth |\n| --- | --- | --- |\n"
    rows = "".join(f"| Region-{i:02d} | ${i * 10}M | +{i}% |\n" for i in range(1, 15))
    md = f"## Metrics\n\n{header}{rows}"

    splitter = Splitter(chunk_size=220, chunk_overlap=20)
    chunks = splitter.split(md)

    assert len(chunks) >= 2
    for c in chunks:
        assert "[Metrics]" in c.content
        assert "| Region | Revenue | Growth |" in c.content
        assert "| --- | --- | --- |" in c.content


# ---------------------------------------------------------------------------
# Shared in-memory SQLite fixture for real-SQLAlchemy route/worker tests
# ---------------------------------------------------------------------------

@pytest.fixture
async def sqlite_session(monkeypatch):
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
    from db.base import Base

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    @asynccontextmanager
    async def _get_session():
        async with factory() as s:
            yield s

    for target in (
        "db.base.get_session",
        "db.helpers.get_session",
        "api.routes.documents.get_session",
        "api.routes.knowledgebase.get_session",
        "api.routes.edited.get_session",
        "api.routes.events.get_session",
        "worker.handlers.get_session",
    ):
        monkeypatch.setattr(target, _get_session, raising=False)

    async with factory() as s:
        yield s

    await engine.dispose()


# ---------------------------------------------------------------------------
# 4. /query doc_ids scoping
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_query_route_propagates_doc_ids_to_store(client):
    kb_id = "kb-scoped-1"

    mock_store = AsyncMock()
    mock_store.vector_search = AsyncMock(return_value=[
        SearchResult(chunk_id="c1", content="scoped hit", score=0.95, doc_id="doc-a"),
    ])
    mock_store.keyword_search = AsyncMock(return_value=[])

    mock_embedder = MagicMock()
    mock_embedder.embed = AsyncMock(return_value=[0.1, 0.2, 0.3])

    with (
        patch("api.routes.query.PgVectorStore.create", new=AsyncMock(return_value=mock_store)),
        patch("api.routes.query.get_embedder", return_value=mock_embedder),
    ):
        resp = await client.post(
            f"/v1/knowledgebases/{kb_id}/query",
            json={
                "query": "key metric",
                "doc_ids": ["doc-a", "doc-a", "doc-b"],
                "retrieve_only": True,
                "top_k": 5,
            },
        )

    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert len(data["sources"]) == 1
    assert data["sources"][0]["doc_id"] == "doc-a"
    mock_store.vector_search.assert_awaited_once()
    assert mock_store.vector_search.call_args.kwargs["doc_ids"] == ["doc-a", "doc-b"]
    assert mock_store.keyword_search.call_args.kwargs["doc_ids"] == ["doc-a", "doc-b"]


# ---------------------------------------------------------------------------
# 5. prefer_edited in /structure, /context (doc & KB), and edited reindex
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_prefer_edited_across_structure_and_context_and_reindex(client, sqlite_session):
    kb = KnowledgeBase(id="kb-ed-1", name="edited-kb")
    doc = Document(
        id="doc-ed-1",
        kb_id=kb.id,
        title="Deck",
        source="deck.pptx",
        status="completed",
        index_status="completed",
        image_status="none",
        content="# Original Heading\n\nOriginal parsed body.",
        edited_storage_key="edits/kb-ed-1/doc-ed-1/1/content.md",
        edited_revision=1,
    )
    sqlite_session.add_all([kb, doc])
    await sqlite_session.commit()

    fake_storage = AsyncMock()
    fake_storage.get = AsyncMock(
        return_value=b"# Polished Script Heading\n\nCleaned narrative for video script.",
    )
    fake_storage.put = AsyncMock()
    fake_storage.presign_url = AsyncMock(return_value="https://example.invalid/signed")

    with patch("api.routes.edited.get_storage", new=AsyncMock(return_value=fake_storage)):
        # Default /structure uses parsed content
        r_parsed = await client.get(f"/v1/knowledgebases/{kb.id}/documents/{doc.id}/structure")
        assert r_parsed.status_code == 200
        assert r_parsed.json()["content_source"] == "parsed"
        assert r_parsed.json()["sections"][0]["title"] == "Original Heading"

        # prefer_edited=true uses edited rendition
        r_edited = await client.get(
            f"/v1/knowledgebases/{kb.id}/documents/{doc.id}/structure?prefer_edited=true",
        )
        assert r_edited.status_code == 200
        assert r_edited.json()["content_source"] == "edited"
        assert r_edited.json()["sections"][0]["title"] == "Polished Script Heading"

        # Single-doc /context with prefer_edited=true
        r_ctx = await client.post(
            f"/v1/knowledgebases/{kb.id}/documents/{doc.id}/context",
            json={"max_chars": 4000, "prefer_edited": True},
        )
        assert r_ctx.status_code == 200
        assert r_ctx.json()["content_source"] == "edited"
        assert "Cleaned narrative for video script." in r_ctx.json()["content"]

        # KB-level /context with prefer_edited=true
        r_kb_ctx = await client.post(
            f"/v1/knowledgebases/{kb.id}/context",
            json={"max_chars": 4000, "prefer_edited": True},
        )
        assert r_kb_ctx.status_code == 200
        kb_data = r_kb_ctx.json()
        assert kb_data["documents"][0]["content_source"] == "edited"
        assert "Cleaned narrative for video script." in kb_data["content"]

        # PUT .../edited with reindex=True enqueues index_document(use_edited=True)
        enqueued: list[tuple] = []

        def _spy_enqueue(session, task_type, payload, **_kw):
            enqueued.append((task_type, payload))
            return "t-edit-idx"

        with patch("worker.queue.enqueue_in_session", side_effect=_spy_enqueue):
            r_put = await client.put(
                f"/v1/knowledgebases/{kb.id}/documents/{doc.id}/edited",
                json={"content": "# V2 Edited\n\nUpdated body.", "reindex": True},
            )
        assert r_put.status_code == 200
        assert enqueued == [
            ("index_document", {"doc_id": doc.id, "kb_id": kb.id, "use_edited": True}),
        ]


@pytest.mark.asyncio
async def test_handle_index_document_uses_edited_and_atomic_replace(sqlite_session):
    from worker.handlers import handle_index_document

    kb = KnowledgeBase(id="kb-ed-2", name="kb2")
    doc = Document(
        id="doc-ed-2",
        kb_id=kb.id,
        title="Doc",
        source="doc.md",
        status="completed",
        index_status="pending",
        image_status="none",
        content="# Old\n\nOld text.",
        edited_storage_key="edits/kb-ed-2/doc-ed-2/1/content.md",
        edited_revision=1,
    )
    sqlite_session.add_all([kb, doc])
    await sqlite_session.commit()

    fake_storage = AsyncMock()
    fake_storage.get = AsyncMock(return_value=b"# Revised\n\nBrand new indexed text.")

    fake_embedder = MagicMock()
    fake_embedder.embed_batch = AsyncMock(return_value=[[0.1, 0.2, 0.3]])

    fake_store = AsyncMock()
    fake_store.__aenter__ = AsyncMock(return_value=fake_store)
    fake_store.__aexit__ = AsyncMock(return_value=None)
    fake_store.replace_doc_text_chunks = AsyncMock()

    with (
        patch("api.routes.edited.get_storage", new=AsyncMock(return_value=fake_storage)),
        patch("worker.handlers.get_embedder", return_value=fake_embedder),
        patch("worker.handlers.PgVectorStore.create", new=AsyncMock(return_value=fake_store)),
        patch("worker.handlers._index_document_images", new=AsyncMock(return_value=0)),
    ):
        await handle_index_document({"doc_id": doc.id, "kb_id": kb.id, "use_edited": True})

    fake_store.replace_doc_text_chunks.assert_awaited_once()
    call_doc_id, chunk_data = fake_store.replace_doc_text_chunks.call_args.args
    assert call_doc_id == doc.id
    assert len(chunk_data) == 1
    assert "Brand new indexed text." in chunk_data[0].content
    assert "[Revised]" in chunk_data[0].content


# ---------------------------------------------------------------------------
# 6. KB-level multiplexed SSE stream
# ---------------------------------------------------------------------------

def _parse_sse(raw: str) -> list[tuple[str, dict]]:
    events: list[tuple[str, dict]] = []
    cur_event = ""
    for line in raw.splitlines():
        if line.startswith("event: "):
            cur_event = line[len("event: "):].strip()
        elif line.startswith("data: "):
            events.append((cur_event, json.loads(line[len("data: "):])))
    return events


@pytest.mark.asyncio
async def test_kb_events_stream_immediate_done_and_deleted(client, sqlite_session):
    kb = KnowledgeBase(id="kb-sse-1", name="sse-kb")
    d1 = Document(
        id="d-done-1", kb_id=kb.id, title="A", source="a.pdf",
        status="completed", index_status="completed", image_status="none", content="ok",
    )
    sqlite_session.add_all([kb, d1])
    await sqlite_session.commit()

    resp = await client.get(
        f"/v1/knowledgebases/{kb.id}/events?doc_ids={d1.id},missing-doc",
    )
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")
    events = _parse_sse(resp.text)
    ev_names = [e[0] for e in events]
    assert ev_names == ["status", "deleted", "done"]
    assert events[0][1]["doc_id"] == d1.id
    assert events[1][1]["doc_id"] == "missing-doc"
    done = events[2][1]
    assert done["total"] == 2
    assert done["completed"] == 1
    assert done["deleted"] == 1


@pytest.mark.asyncio
async def test_kb_events_stream_multiplexes_transitions_to_done(client, sqlite_session):
    kb = KnowledgeBase(id="kb-sse-2", name="sse-kb-2")
    d1 = Document(
        id="d-live-1", kb_id=kb.id, title="A", source="a.pdf",
        status="queued", index_status="pending", image_status="pending", content="",
    )
    d2 = Document(
        id="d-live-2", kb_id=kb.id, title="B", source="b.pdf",
        status="parsing", index_status="pending", image_status="none", content="",
    )
    sqlite_session.add_all([kb, d1, d2])
    await sqlite_session.commit()

    step = 0

    async def _fake_wakeups(_doc_ids, **_kw):
        nonlocal step
        for target in (d1.id, d2.id):
            step += 1
            if step == 1:
                d1.status = "completed"
                d1.image_status = "none"
                await sqlite_session.commit()
            elif step == 2:
                d2.status = "failed"
                d2.error_code = 1215
                await sqlite_session.commit()
            yield target

    with patch("api.routes.events.wait_for_docs_wakeups", side_effect=_fake_wakeups):
        resp = await client.get(
            f"/v1/knowledgebases/{kb.id}/events?doc_ids={d1.id},{d2.id}&wait_vision=true",
        )

    assert resp.status_code == 200
    events = _parse_sse(resp.text)
    assert events[-1][0] == "done"
    done = events[-1][1]
    assert done["completed"] == 1
    assert done["failed"] == 1
    assert done["total"] == 2


@pytest.mark.asyncio
async def test_kb_events_validation_errors(client, sqlite_session):
    kb = KnowledgeBase(id="kb-sse-3", name="sse-kb-3")
    sqlite_session.add(kb)
    await sqlite_session.commit()

    r_empty = await client.get(f"/v1/knowledgebases/{kb.id}/events?doc_ids=,,,")
    assert r_empty.status_code == 422

    too_many = ",".join(f"d{i}" for i in range(51))
    r_many = await client.get(f"/v1/knowledgebases/{kb.id}/events?doc_ids={too_many}")
    assert r_many.status_code == 422

    r_404 = await client.get("/v1/knowledgebases/no-such-kb/events?doc_ids=d1")
    assert r_404.status_code == 404
