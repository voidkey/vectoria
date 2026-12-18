import logging
from fastapi import APIRouter, Depends, Request
from fastapi import Query
from sqlalchemy import select, func

from api.auth import get_principal
from api.errors import AppError, ErrorCode
from api.kb_access import owner_filter
from api.rate_limit import RATE_LIMITED_RESPONSE, rate_limit
from api.schemas import (
    DocumentProfileResponse,
    KBContextDocumentItem,
    KBContextImageItem,
    KBContextRequest,
    KBContextResponse,
    KnowledgeBaseCreate,
    KnowledgeBaseListResponse,
    KnowledgeBaseResponse,
)
from config import get_settings
from db.base import get_session
from db.models import Document, DocumentImage, KnowledgeBase
from storage import get_storage
from vectorstore.pgvector import PgVectorStore

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/knowledgebases")


@router.post(
    "",
    response_model=KnowledgeBaseResponse,
    status_code=201,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[Depends(rate_limit(
        "kb_create",
        rate=lambda: get_settings().ratelimit_kb_create_per_min,
        per_seconds=60,
    ))],
)
async def create_kb(body: KnowledgeBaseCreate, request: Request):
    principal = get_principal(request)
    async with get_session() as session:
        kb = KnowledgeBase(
            name=body.name, description=body.description,
            # The creating user owns it; a service creating for itself leaves
            # it unowned (reachable by services only).
            owner_uid=principal.uid,
            owner_team_id=principal.team_id,
        )
        session.add(kb)
        await session.commit()
        await session.refresh(kb)
        return KnowledgeBaseResponse(
            id=kb.id, name=kb.name, description=kb.description,
            created_at=kb.created_at.isoformat(),
        )


@router.get("", response_model=KnowledgeBaseListResponse)
async def list_kbs(
    request: Request, offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=200),
):
    # Scoped callers see only KBs they own — never unowned legacy ones, so
    # the listing can't be used to harvest ids.
    where = owner_filter(get_principal(request))
    count_q = select(func.count()).select_from(KnowledgeBase)
    list_q = select(KnowledgeBase)
    if where is not None:
        count_q, list_q = count_q.where(where), list_q.where(where)
    async with get_session() as session:
        total = await session.scalar(count_q)
        result = await session.execute(
            list_q.order_by(KnowledgeBase.created_at.desc())
            .offset(offset).limit(limit)
        )
        kbs = result.scalars().all()
        return KnowledgeBaseListResponse(
            total=total or 0, offset=offset, limit=limit,
            items=[
                KnowledgeBaseResponse(id=kb.id, name=kb.name, description=kb.description,
                                      created_at=kb.created_at.isoformat())
                for kb in kbs
            ],
        )


@router.delete("/{kb_id}", status_code=204)
async def delete_kb(kb_id: str):
    async with get_session() as session:
        result = await session.execute(select(KnowledgeBase).where(KnowledgeBase.id == kb_id))
        kb = result.scalar_one_or_none()
        if not kb:
            raise AppError(404, ErrorCode.NOT_FOUND, "KnowledgeBase not found")

        # Delete vectors
        async with await PgVectorStore.create() as store:
            await store.delete_by_kb(kb_id)

        # Clean up S3 files (uploaded docs, images, edited renditions, captures)
        obj_storage = await get_storage()
        await obj_storage.delete_prefix(f"upload_files/{kb_id}/")
        await obj_storage.delete_prefix(f"images/{kb_id}/")
        await obj_storage.delete_prefix(f"edits/{kb_id}/")
        await obj_storage.delete_prefix(f"captures/{kb_id}/")

        await session.delete(kb)
        await session.commit()


@router.post(
    "/{kb_id}/context",
    response_model=KBContextResponse,
    responses=RATE_LIMITED_RESPONSE,
    dependencies=[Depends(rate_limit(
        "query",
        rate=lambda: get_settings().ratelimit_query_per_min,
        per_seconds=60,
    ))],
)
async def pack_kb_context_route(kb_id: str, body: KBContextRequest):
    """Multi-document budget-aware context packing across a KnowledgeBase.

    Allocates ``max_chars`` across completed documents in ``kb_id`` (optionally
    scoped to ``doc_ids``), combining KB-wide semantic retrieval (when indexed)
    with lexical + visual-metadata scoring so downstream LLM/agent workflows
    receive a bounded, multi-source context bundle with aligned images.
    """
    import asyncio
    from api.routes.edited import resolve_document_text
    from api.routes.images import build_image_responses
    from parsers.postprocess import pack_kb_context

    has_query = bool(body.query and body.query.strip())

    # Validate KB exists BEFORE spending any embedding / vector-search call.
    async with get_session() as session:
        kb = (await session.execute(
            select(KnowledgeBase).where(KnowledgeBase.id == kb_id)
        )).scalar_one_or_none()
        if not kb:
            raise AppError(404, ErrorCode.NOT_FOUND, "KnowledgeBase not found")

        doc_stmt = (
            select(Document)
            .where(
                Document.kb_id == kb_id,
                Document.kind == "document",
                Document.status == "completed",
            )
            .order_by(Document.created_at.desc())
        )
        if body.doc_ids:
            # Fetch all requested doc_ids (already capped at 50 by schema) so
            # caller ordering is honored before max_docs slicing.
            doc_stmt = doc_stmt.where(Document.id.in_(body.doc_ids))
            docs = list((await session.execute(doc_stmt)).scalars().all())
        else:
            candidate_limit = 50 if has_query else body.max_docs
            docs = list((await session.execute(doc_stmt.limit(candidate_limit))).scalars().all())

    # Optional KB-wide semantic retrieval boost (includes multimodal image chunks).
    raw_hits: list[dict] = []
    if has_query and body.use_retrieval and get_settings().enable_indexing and docs:
        try:
            from rag.embedder import get_embedder
            embedder = get_embedder()
            q_emb = await embedder.embed(body.query.strip())
            async with await PgVectorStore.create() as store:
                if body.doc_ids:
                    hits = await store.vector_search(
                        q_emb, kb_id, top_k=30, doc_ids=list(body.doc_ids),
                    )
                else:
                    hits = await store.vector_search(q_emb, kb_id, top_k=30)
            raw_hits = [
                {
                    "doc_id": h.doc_id,
                    "content": h.content,
                    "score": h.score,
                    "parent_id": h.parent_id,
                }
                for h in hits
            ]
        except Exception:
            logger.warning(
                "pack_kb_context: vector retrieval fallback to lexical for kb=%s",
                kb_id, exc_info=True,
            )

    # Pull in any vector-retrieved older docs not in the recent-50 window,
    # then batch-load all DocumentImage rows for the final candidate set.
    db_images_by_doc: dict[str, list[DocumentImage]] = {}
    if docs:
        async with get_session() as session:
            if raw_hits and not body.doc_ids:
                seen_ids = {d.id for d in docs}
                missing_hit_ids = [
                    h["doc_id"] for h in raw_hits
                    if h["doc_id"] not in seen_ids
                ]
                if missing_hit_ids:
                    extra_docs = list((await session.execute(
                        select(Document).where(
                            Document.kb_id == kb_id,
                            Document.kind == "document",
                            Document.status == "completed",
                            Document.id.in_(missing_hit_ids),
                        )
                    )).scalars().all())
                    docs.extend(extra_docs)

            doc_id_list = [d.id for d in docs]
            img_rows = (await session.execute(
                select(DocumentImage)
                .where(DocumentImage.doc_id.in_(doc_id_list))
                .order_by(DocumentImage.doc_id, DocumentImage.image_index)
            )).scalars().all()
            for img in img_rows:
                db_images_by_doc.setdefault(img.doc_id, []).append(img)

    # Preserve caller-supplied doc_ids order when no query re-ranks them.
    if body.doc_ids and not has_query:
        order_map = {did: i for i, did in enumerate(body.doc_ids)}
        docs.sort(key=lambda d: order_map.get(d.id, len(order_map)))
        docs = docs[:body.max_docs]

    allowed_ids = {d.id for d in docs}
    retrieved_chunks = [h for h in raw_hits if h["doc_id"] in allowed_ids]

    resolved_texts = await asyncio.gather(
        *(resolve_document_text(d, prefer_edited=body.prefer_edited) for d in docs)
    ) if docs else []
    content_source_by_doc: dict[str, str] = {}
    doc_inputs: list[dict] = []
    for d, (resolved_text, c_src) in zip(docs, resolved_texts):
        content_source_by_doc[d.id] = c_src
        imgs_for_doc = db_images_by_doc.get(d.id, [])
        doc_inputs.append({
            "doc_id": d.id,
            "title": d.title or "",
            "source": d.source or "",
            "source_type": "file" if getattr(d, "storage_key", None) else "url",
            "content": resolved_text,
            "page_count": getattr(d, "page_count", None),
            "image_status": getattr(d, "image_status", "") or "",
            "images": [
                {
                    "index": im.image_index,
                    "width": im.width,
                    "height": im.height,
                    "category": getattr(im, "category", "") or "",
                    "description": im.description or "",
                    "verbatim_text": getattr(im, "verbatim_text", "") or "",
                    "vision_status": im.vision_status or "pending",
                    "section_title": im.section_title or "",
                    "context": im.context or "",
                    "page": im.page,
                }
                for im in imgs_for_doc
            ],
        })

    packed = pack_kb_context(
        doc_inputs,
        max_chars=body.max_chars,
        query=body.query,
        max_docs=body.max_docs,
        exclude_decorative=body.exclude_decorative,
        retrieved_chunks=retrieved_chunks,
    )

    # Hydrate presigned URLs + stable_url only for images surviving packing.
    images_out: list[KBContextImageItem] = []
    if body.include_images and packed["images"]:
        keep_by_doc: dict[str, set[int]] = {}
        for im in packed["images"]:
            did = im.get("doc_id")
            idx = im.get("index")
            if did and isinstance(idx, int):
                keep_by_doc.setdefault(did, set()).add(idx)
        for doc_summary in packed["documents"]:
            did = doc_summary["doc_id"]
            keep_idxs = keep_by_doc.get(did)
            if not keep_idxs:
                continue
            selected_db = [
                img for img in db_images_by_doc.get(did, [])
                if img.image_index in keep_idxs
            ]
            hydrated = await build_image_responses(
                selected_db,
                kb_id=kb_id,
                doc_id=did,
                exclude_decorative=body.exclude_decorative,
            )
            for item in hydrated:
                images_out.append(KBContextImageItem(doc_id=did, **item.model_dump()))

    return KBContextResponse(
        kb_id=kb_id,
        strategy=packed["strategy"],
        truncated=packed["truncated"],
        total_chars=packed["total_chars"],
        returned_chars=packed["returned_chars"],
        doc_count=packed["doc_count"],
        included_doc_count=packed["included_doc_count"],
        documents=[
            KBContextDocumentItem(
                doc_id=ds["doc_id"],
                title=ds["title"],
                source=ds["source"],
                strategy=ds["strategy"],
                content_source=content_source_by_doc.get(ds["doc_id"], "parsed"),
                total_chars=ds["total_chars"],
                returned_chars=ds["returned_chars"],
                selected_section_indexes=ds["selected_section_indexes"],
                doc_profile=DocumentProfileResponse(**ds["doc_profile"]),
            )
            for ds in packed["documents"]
        ],
        content=packed["content"],
        images=images_out,
    )
