from fastapi import APIRouter, Depends, Request
from fastapi import Query
from sqlalchemy import select, func

from api.auth import get_principal
from api.errors import AppError, ErrorCode
from api.kb_access import owner_filter
from api.rate_limit import RATE_LIMITED_RESPONSE, rate_limit
from api.schemas import KnowledgeBaseCreate, KnowledgeBaseResponse, KnowledgeBaseListResponse
from config import get_settings
from db.base import get_session
from db.models import KnowledgeBase
from storage import get_storage
from vectorstore.pgvector import PgVectorStore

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
