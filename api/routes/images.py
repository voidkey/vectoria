import asyncio

from fastapi import APIRouter, Query
from fastapi.responses import RedirectResponse
from sqlalchemy import select

from api.errors import AppError, ErrorCode
from api.schemas import DocumentImageResponse, DocumentImagesListResponse
from api.image_utils import compute_aspect_ratio, compute_orientation, is_decorative_image
from db.base import get_session
from db.models import Document, DocumentImage
from storage import get_storage

router = APIRouter(prefix="/knowledgebases")


def _safe_str(obj: object, attr: str, default: str = "") -> str:
    val = getattr(obj, attr, default)
    return val if isinstance(val, str) else default


def _safe_int(obj: object, attr: str) -> int | None:
    val = getattr(obj, attr, None)
    return val if isinstance(val, int) and not isinstance(val, bool) else None


async def build_image_responses(
    db_images: list[DocumentImage],
    *,
    kb_id: str,
    doc_id: str,
    exclude_decorative: bool = False,
) -> list[DocumentImageResponse]:
    """Hydrate presigned URLs + deterministic visual metadata for DocumentImage rows."""
    if not db_images:
        return []

    filtered: list[tuple[DocumentImage, str, bool]] = []
    for img in db_images:
        cat = _safe_str(img, "category", "")
        w = _safe_int(img, "width")
        h = _safe_int(img, "height")
        decorative = is_decorative_image(category=cat, width=w, height=h)
        if exclude_decorative and decorative:
            continue
        filtered.append((img, cat, decorative))

    if not filtered:
        return []

    obj_storage = await get_storage()

    async def _presign(
        img: DocumentImage, cat: str, decorative: bool,
    ) -> DocumentImageResponse:
        url = await obj_storage.presign_url(img.storage_key)
        w = _safe_int(img, "width")
        h = _safe_int(img, "height")
        return DocumentImageResponse(
            id=img.id,
            url=url,
            filename=img.filename,
            index=img.image_index,
            width=w,
            height=h,
            aspect_ratio=compute_aspect_ratio(w or 0, h or 0),
            description=_safe_str(img, "description", ""),
            category=cat,
            type=cat or "unknown",
            verbatim_text=_safe_str(img, "verbatim_text", ""),
            orientation=compute_orientation(w, h),
            is_decorative=decorative,
            stable_url=f"/v1/knowledgebases/{kb_id}/documents/{doc_id}/images/{img.id}",
            vision_status=_safe_str(img, "vision_status", "pending"),
            alt=_safe_str(img, "alt", ""),
            context=_safe_str(img, "context", ""),
            section_title=_safe_str(img, "section_title", ""),
            page=_safe_int(img, "page"),
        )

    return list(await asyncio.gather(*(_presign(img, cat, dec) for img, cat, dec in filtered)))


@router.get(
    "/{kb_id}/documents/{doc_id}/images",
    response_model=DocumentImagesListResponse,
)
async def get_document_images(
    kb_id: str,
    doc_id: str,
    exclude_decorative: bool = Query(
        False,
        description="When true, omit QR codes, follow banners, dividers, and tiny decorative assets.",
    ),
):
    async with get_session() as session:
        # Verify document exists
        doc_result = await session.execute(
            select(Document).where(Document.id == doc_id, Document.kb_id == kb_id)
        )
        if not doc_result.scalar_one_or_none():
            raise AppError(404, ErrorCode.NOT_FOUND, "Document not found")

        # Fetch all images for this document
        img_result = await session.execute(
            select(DocumentImage)
            .where(DocumentImage.doc_id == doc_id)
            .order_by(DocumentImage.image_index)
        )
        db_images = list(img_result.scalars().all())

    images = await build_image_responses(
        db_images, kb_id=kb_id, doc_id=doc_id, exclude_decorative=exclude_decorative,
    )
    return DocumentImagesListResponse(doc_id=doc_id, images=images)


@router.get(
    "/{kb_id}/documents/{doc_id}/images/{image_id}",
    status_code=307,
    response_class=RedirectResponse,
)
async def get_document_image(kb_id: str, doc_id: str, image_id: str):
    """Stable, non-expiring handle for one image; 307s to a fresh presign.

    The list endpoint above hands out presigned URLs, which expire. That
    is fine for a UI rendering a document right now, but it breaks the
    edited-content flow: a caller who cleans up our markdown will embed
    whatever image URLs they were given, store that markdown back via
    ``PUT .../edited``, and end up with a document full of dead links
    once the signatures lapse. This route is the URL that is safe to
    persist — it re-signs on every request, so it never goes stale.

    307 rather than 302 so the method is preserved verbatim, and
    ``no-store`` so an intermediary can't cache the redirect past the
    lifetime of the signature it points at.
    """
    async with get_session() as session:
        result = await session.execute(
            select(DocumentImage)
            .join(Document, Document.id == DocumentImage.doc_id)
            # kb_id is filtered on the Document, not the denormalised copy
            # on DocumentImage, so tenant isolation holds even if the two
            # ever drift.
            .where(
                DocumentImage.id == image_id,
                DocumentImage.doc_id == doc_id,
                Document.kb_id == kb_id,
            )
        )
        img = result.scalar_one_or_none()
    if img is None:
        raise AppError(404, ErrorCode.NOT_FOUND, "Image not found")

    obj_storage = await get_storage()
    url = await obj_storage.presign_url(img.storage_key)
    return RedirectResponse(url, status_code=307, headers={"Cache-Control": "no-store"})
