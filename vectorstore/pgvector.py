from __future__ import annotations
import json
import asyncpg
from vectorstore.base import VectorStore, ChunkData, SearchResult
from config import get_settings


_CREATE_EXTENSION = "CREATE EXTENSION IF NOT EXISTS vector"
_CREATE_TRGM_EXTENSION = "CREATE EXTENSION IF NOT EXISTS pg_trgm"
_CREATE_CHUNKS_TABLE = """
CREATE TABLE IF NOT EXISTS chunks (
    id          TEXT PRIMARY KEY,
    doc_id      TEXT NOT NULL,
    kb_id       TEXT NOT NULL,
    content     TEXT NOT NULL,
    embedding   vector({dim}),
    chunk_index INTEGER NOT NULL DEFAULT 0,
    parent_id   TEXT
)
"""
_CREATE_INDEXES = [
    "CREATE INDEX IF NOT EXISTS chunks_kb_id_idx ON chunks (kb_id)",
    "CREATE INDEX IF NOT EXISTS chunks_doc_id_idx ON chunks (doc_id)",
    # W6-1a: trigram index serves the keyword path. Works for CJK
    # content where the 'simple' tsvector tokenizer collapsed every
    # Chinese paragraph into a single unmatchable token. (Legacy
    # ``content_tsv`` column + ``chunks_tsv_idx`` dropped in W6-6
    # migration b8c9d0e1f2a3.)
    "CREATE INDEX IF NOT EXISTS chunks_content_trgm_idx ON chunks USING GIN (content gin_trgm_ops)",
    # W6-1a: HNSW keeps vector search latency flat as the KB grows.
    # vector_cosine_ops matches the <=> distance operator used below.
    "CREATE INDEX IF NOT EXISTS chunks_embedding_hnsw_idx "
    "ON chunks USING hnsw (embedding vector_cosine_ops) "
    "WITH (m = 16, ef_construction = 64)",
]

# ---------------------------------------------------------------------------
# Module-level connection pool (lazily initialised, shared across requests)
# ---------------------------------------------------------------------------
_pool: asyncpg.Pool | None = None
_pool_initialised: bool = False
_supports_iterative_scan: bool = False


async def _get_pool() -> asyncpg.Pool:
    """Return (and lazily create) the shared asyncpg connection pool."""
    global _pool, _pool_initialised, _supports_iterative_scan  # noqa: PLW0603
    if _pool is not None:
        return _pool
    cfg = get_settings()
    dsn = cfg.database_url.get_secret_value().replace("+asyncpg", "")
    _pool = await asyncpg.create_pool(dsn, min_size=2, max_size=10)
    if not _pool_initialised:
        # Safety net: ensure table exists even if Alembic migration hasn't run.
        # Canonical schema lives in alembic migrations c3d4e5f6a7b8 (initial)
        # and a7b8c9d0e1f2 (trigram + HNSW).
        async with _pool.acquire() as conn:
            await conn.execute(_CREATE_EXTENSION)
            await conn.execute(_CREATE_TRGM_EXTENSION)
            await conn.execute(_CREATE_CHUNKS_TABLE.format(dim=cfg.embedding_dimensions))
            for idx_sql in _CREATE_INDEXES:
                await conn.execute(idx_sql)
            # pgvector >= 0.8 exposes hnsw.iterative_scan which prevents
            # pre-filtered queries (WHERE kb_id = ... AND doc_id = ANY(...))
            # from under-returning results on shared multi-tenant HNSW indexes.
            try:
                has_iter = await conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM pg_settings WHERE name = 'hnsw.iterative_scan')"
                )
                _supports_iterative_scan = bool(has_iter)
            except Exception:
                _supports_iterative_scan = False
        _pool_initialised = True
    return _pool


async def close_pool() -> None:
    """Shut down the pool. Called from app lifespan."""
    global _pool, _pool_initialised, _supports_iterative_scan  # noqa: PLW0603
    if _pool is not None:
        await _pool.close()
        _pool = None
        _pool_initialised = False
        _supports_iterative_scan = False


class PgVectorStore(VectorStore):
    def __init__(self, pool: asyncpg.Pool, dimensions: int = 1536):
        self._pool = pool
        self._dims = dimensions

    @classmethod
    async def create(cls) -> "PgVectorStore":
        cfg = get_settings()
        pool = await _get_pool()
        return cls(pool, dimensions=cfg.embedding_dimensions)

    async def upsert(self, chunks: list[ChunkData]) -> None:
        records = [
            (c.id, c.doc_id, c.kb_id, c.content, json.dumps(c.embedding), c.chunk_index, c.parent_id)
            for c in chunks
        ]
        async with self._pool.acquire() as conn:
            await conn.executemany(
                """
                INSERT INTO chunks (id, doc_id, kb_id, content, embedding, chunk_index, parent_id)
                VALUES ($1, $2, $3, $4, $5::vector, $6, $7)
                ON CONFLICT (id) DO UPDATE SET content=EXCLUDED.content, embedding=EXCLUDED.embedding, chunk_index=EXCLUDED.chunk_index, parent_id=EXCLUDED.parent_id
                """,
                records,
            )

    async def replace_doc_text_chunks(self, doc_id: str, chunks: list[ChunkData]) -> None:
        """Atomically replace text chunks for ``doc_id`` without touching image chunks.

        Prevents stale duplicate chunks when a document is re-indexed (e.g.
        after an edited-rendition reindex or a retry after partial work) while
        preserving any existing multimodal ``image://`` chunks.
        """
        records = [
            (c.id, c.doc_id, c.kb_id, c.content, json.dumps(c.embedding), c.chunk_index, c.parent_id)
            for c in chunks
        ]
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "DELETE FROM chunks WHERE doc_id = $1 AND (parent_id IS NULL OR parent_id NOT LIKE 'image://%')",
                    doc_id,
                )
                if records:
                    await conn.executemany(
                        """
                        INSERT INTO chunks (id, doc_id, kb_id, content, embedding, chunk_index, parent_id)
                        VALUES ($1, $2, $3, $4, $5::vector, $6, $7)
                        ON CONFLICT (id) DO UPDATE SET content=EXCLUDED.content, embedding=EXCLUDED.embedding, chunk_index=EXCLUDED.chunk_index, parent_id=EXCLUDED.parent_id
                        """,
                        records,
                    )

    async def vector_search(
        self,
        embedding: list[float],
        kb_id: str,
        top_k: int,
        *,
        doc_ids: list[str] | None = None,
    ) -> list[SearchResult]:
        """Cosine-distance nearest-neighbour search under a ``kb_id`` (and optional ``doc_ids``) filter.

        ``SET LOCAL hnsw.ef_search`` MUST execute inside an explicit transaction
        block in asyncpg — outside a transaction PostgreSQL discards ``SET LOCAL``
        immediately before the following ``SELECT``. When running on pgvector
        >= 0.8 we also enable ``hnsw.iterative_scan = relaxed_order`` inside the
        same transaction so filtered queries on shared multi-tenant HNSW indexes
        do not under-return results.
        """
        if doc_ids is not None and len(doc_ids) == 0:
            return []
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                ef_search = max(40, int(top_k) * 4)
                await conn.execute(f"SET LOCAL hnsw.ef_search = {ef_search}")
                if _supports_iterative_scan:
                    await conn.execute("SET LOCAL hnsw.iterative_scan = relaxed_order")
                if doc_ids is not None:
                    rows = await conn.fetch(
                        """
                        SELECT id, content, doc_id, parent_id,
                               1 - (embedding <=> $1::vector) AS score
                        FROM chunks
                        WHERE kb_id = $2 AND doc_id = ANY($3::text[])
                        ORDER BY embedding <=> $1::vector
                        LIMIT $4
                        """,
                        json.dumps(embedding), kb_id, list(doc_ids), top_k,
                    )
                else:
                    rows = await conn.fetch(
                        """
                        SELECT id, content, doc_id, parent_id,
                               1 - (embedding <=> $1::vector) AS score
                        FROM chunks
                        WHERE kb_id = $2
                        ORDER BY embedding <=> $1::vector
                        LIMIT $3
                        """,
                        json.dumps(embedding), kb_id, top_k,
                    )
        return [SearchResult(chunk_id=r["id"], content=r["content"], score=r["score"], doc_id=r["doc_id"], parent_id=r["parent_id"]) for r in rows]

    async def keyword_search(
        self,
        query: str,
        kb_id: str,
        top_k: int,
        *,
        doc_ids: list[str] | None = None,
    ) -> list[SearchResult]:
        """Trigram word-similarity keyword search (optionally scoped to ``doc_ids``).

        Before W6-1a this used ``to_tsvector('simple', ...)`` + BM25,
        which tokenized CJK paragraphs as a single token and returned
        ~zero recall for Chinese queries.

        We use ``word_similarity(query, content)`` (operator ``%>``)
        rather than the symmetric ``similarity()``. Rationale: content
        chunks are long (512+ chars) and queries are short (5-50
        chars). Symmetric similarity normalizes by the union of
        trigrams so the denominator is dominated by content — a query
        that matches a short substring perfectly still scores near 0.
        ``word_similarity`` finds the best short-window match of the
        query inside content and normalizes by the query length, so
        short-query-in-long-text scoring is meaningful for CJK.

        The GIN ``gin_trgm_ops`` index supports both operators, so
        this is an index-backed lookup (no seq scan).

        Threshold is left at the pg_trgm default (0.6 for
        word_similarity) since word-level matching is far more
        selective than raw similarity and 0.6 correctly separates "the
        query substring appears" from "random noise overlap".
        """
        if doc_ids is not None and len(doc_ids) == 0:
            return []
        async with self._pool.acquire() as conn:
            if doc_ids is not None:
                rows = await conn.fetch(
                    """
                    SELECT id, content, doc_id, parent_id,
                           word_similarity($1, content) AS score
                    FROM chunks
                    WHERE kb_id = $2 AND doc_id = ANY($3::text[]) AND content %> $1
                    ORDER BY score DESC
                    LIMIT $4
                    """,
                    query, kb_id, list(doc_ids), top_k,
                )
            else:
                rows = await conn.fetch(
                    """
                    SELECT id, content, doc_id, parent_id,
                           word_similarity($1, content) AS score
                    FROM chunks
                    WHERE kb_id = $2 AND content %> $1
                    ORDER BY score DESC
                    LIMIT $3
                    """,
                    query, kb_id, top_k,
                )
        return [SearchResult(chunk_id=r["id"], content=r["content"], score=r["score"], doc_id=r["doc_id"], parent_id=r["parent_id"]) for r in rows]

    async def delete_by_doc(self, doc_id: str) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute("DELETE FROM chunks WHERE doc_id = $1", doc_id)

    async def delete_image_chunks(self, doc_id: str) -> None:
        """Delete multimodal image-semantic chunks for ``doc_id`` without touching text chunks."""
        async with self._pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM chunks WHERE doc_id = $1 AND parent_id LIKE 'image://%'",
                doc_id,
            )

    async def delete_by_kb(self, kb_id: str) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute("DELETE FROM chunks WHERE kb_id = $1", kb_id)

    async def get_by_ids(self, chunk_ids: list[str]) -> list[SearchResult]:
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT id, content, doc_id, parent_id FROM chunks WHERE id = ANY($1)",
                chunk_ids,
            )
        return [SearchResult(chunk_id=r["id"], content=r["content"], score=1.0, doc_id=r["doc_id"], parent_id=r["parent_id"]) for r in rows]

    async def close(self) -> None:
        # No-op: pool lifetime is managed at module level, not per-store.
        pass

    async def __aenter__(self) -> "PgVectorStore":
        return self

    async def __aexit__(self, *args) -> None:
        pass
