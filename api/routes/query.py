import httpx
from fastapi import APIRouter, Depends
from openai import AsyncOpenAI

from api.errors import AppError, ErrorCode
from api.rate_limit import RATE_LIMITED_RESPONSE, rate_limit
from api.schemas import QueryRequest, QueryResponse
from config import get_settings
from rag.embedder import get_embedder
from rag.pipeline import build_default_pipeline
from rag.steps.generate import GenerateStep
from rag.steps.query_rewrite import QueryRewriteStep
from rag.steps.rerank import RerankStep
from vectorstore.pgvector import PgVectorStore

router = APIRouter(prefix="/knowledgebases")

_llm_client: AsyncOpenAI | None = None
_rerank_client: httpx.AsyncClient | None = None


def _get_llm_client() -> AsyncOpenAI:
    global _llm_client  # noqa: PLW0603
    if _llm_client is None:
        cfg = get_settings()
        _llm_client = AsyncOpenAI(
            base_url=cfg.openai_base_url,
            api_key=cfg.openai_api_key.get_secret_value(),
        )
    return _llm_client


def _get_rerank_client() -> httpx.AsyncClient:
    global _rerank_client  # noqa: PLW0603
    if _rerank_client is None:
        _rerank_client = httpx.AsyncClient(timeout=30.0)
    return _rerank_client


@router.post(
    "/{kb_id}/query",
    response_model=QueryResponse,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[Depends(rate_limit(
        "query",
        rate=lambda: get_settings().ratelimit_query_per_min,
        per_seconds=60,
    ))],
)
async def query_kb(kb_id: str, body: QueryRequest):
    if not get_settings().enable_indexing:
        raise AppError(
            503, ErrorCode.INDEXING_DISABLED,
            "Retrieval is disabled on this deployment (ENABLE_INDEXING=false); "
            "no search index is maintained.",
        )
    if not body.query.strip():
        raise AppError(422, ErrorCode.QUERY_ERROR, "query must not be empty")

    store = await PgVectorStore.create()
    embedder = get_embedder()

    pipeline = build_default_pipeline(
        store=store, embedder=embedder,
        llm_client=_get_llm_client(), rerank_client=_get_rerank_client(),
    )

    # Apply per-request overrides. The default pipeline config lives
    # in ``build_default_pipeline`` + ``Settings``; this block lets a
    # caller flip behavior per request without touching config.
    for step in pipeline.steps:
        if isinstance(step, QueryRewriteStep) and not body.query_rewrite:
            step.enabled = False
        elif isinstance(step, RerankStep) and body.rerank:
            step.enabled = True
        elif isinstance(step, GenerateStep) and body.retrieve_only:
            # retrieve_only skips LLM answer generation entirely —
            # sources still populate but answer stays empty. Eval
            # and "raw retrieval for custom prompting" use this.
            step.enabled = False

    scoped_doc_ids: list[str] | None = None
    if body.doc_ids is not None:
        scoped_doc_ids = list(dict.fromkeys(d.strip() for d in body.doc_ids if d and d.strip()))

    if scoped_doc_ids is not None:
        ctx = await pipeline.run(
            body.query, kb_id=kb_id, top_k=body.top_k, doc_ids=scoped_doc_ids,
        )
    else:
        ctx = await pipeline.run(body.query, kb_id=kb_id, top_k=body.top_k)

    # GenerateStep owns the sources-from-final_results conversion; when
    # it's skipped (retrieve_only) we populate the same shape here so
    # the response contract doesn't change — callers always get
    # ``sources`` regardless of whether the LLM ran.
    sources = list(ctx.sources)
    if body.retrieve_only and not sources and ctx.final_results:
        sources = [
            {"chunk_id": r.chunk_id, "content": r.content,
             "score": r.score, "doc_id": r.doc_id}
            for r in ctx.final_results
        ]

    # Enrich multimodal image chunks (parent_id == "image://{idx}") with stable
    # image references in a single batched DB lookup so RAG callers can render
    # cited charts/diagrams directly alongside text citations.
    if sources and ctx.final_results:
        sources = await _enrich_multimodal_sources(kb_id, sources, ctx.final_results)

    return QueryResponse(answer=ctx.answer, sources=sources)


async def _enrich_multimodal_sources(
    kb_id: str, sources: list[dict], final_results: list,
) -> list[dict]:
    """Attach stable image metadata to retrieved multimodal image chunks."""
    from sqlalchemy import select, tuple_
    from db.base import get_session
    from db.models import DocumentImage

    parent_by_chunk = {
        r.chunk_id: getattr(r, "parent_id", None)
        for r in final_results
    }
    img_keys: list[tuple[str, int]] = []
    parsed_idx_by_chunk: dict[str, int] = {}
    for src in sources:
        cid = src.get("chunk_id")
        pid = parent_by_chunk.get(cid) if cid else None
        if isinstance(pid, str) and pid.startswith("image://"):
            try:
                idx = int(pid.split("image://", 1)[1])
            except ValueError:
                continue
            did = src.get("doc_id")
            if did:
                img_keys.append((did, idx))
                parsed_idx_by_chunk[cid] = idx

    if not img_keys:
        return sources

    img_by_key: dict[tuple[str, int], DocumentImage] = {}
    try:
        async with get_session() as session:
            rows = (await session.execute(
                select(DocumentImage).where(
                    DocumentImage.kb_id == kb_id,
                    tuple_(DocumentImage.doc_id, DocumentImage.image_index).in_(img_keys),
                )
            )).scalars().all()
        for row in rows:
            img_by_key[(row.doc_id, row.image_index)] = row
    except Exception:
        # Best-effort metadata enrichment: never fail a completed /query call.
        return sources

    enriched: list[dict] = []
    for src in sources:
        item = dict(src)
        cid = item.get("chunk_id")
        idx = parsed_idx_by_chunk.get(cid) if cid else None
        if idx is not None:
            item["chunk_type"] = "image"
            item["image_index"] = idx
            row = img_by_key.get((item.get("doc_id") or "", idx))
            if row is not None:
                item["image_id"] = row.id
                item["category"] = getattr(row, "category", "") or ""
                item["width"] = row.width
                item["height"] = row.height
                item["stable_url"] = (
                    f"/v1/knowledgebases/{kb_id}/documents/{row.doc_id}/images/{row.id}"
                )
        else:
            item["chunk_type"] = "text"
        enriched.append(item)
    return enriched
