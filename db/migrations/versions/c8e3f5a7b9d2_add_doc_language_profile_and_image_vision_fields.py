"""add document language/profile and structured image vision columns

Revision ID: c8e3f5a7b9d2
Revises: b7d2e4f6a8c1
Create Date: 2026-12-10 18:00:00.000000

Documents:
  language           — optional per-request locale (BCP-47, e.g. ``ja-JP`` /
                       ``en-US`` / ``zh-CN``) persisted at ingest so async
                       vision workers and retries honor the caller's language
                       rather than a single deployment-wide default.
  processing_profile — ``full`` (default) | ``fast`` | ``metadata_only``.
                       Drives staged ingestion so lightweight callers
                       (metadata-only / fast / text-only workflows) don't pay
                       for unused OCR, vision, or embedding work.

Document images:
  category           — structured semantic category emitted by vision
                       (chart, diagram, table, photo, screenshot,
                       illustration, cover, qrcode, banner, decoration, ...).
  verbatim_text      — key readable text / titles / numbers transcribed
                       verbatim from the image (original language).
  vision_language    — resolved language of ``description`` so pHash vision
                       cache lookups only reuse same-language descriptions.

All columns are nullable or carry constant defaults — metadata-only on PG 11+.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'c8e3f5a7b9d2'
down_revision: Union[str, None] = 'b7d2e4f6a8c1'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('documents', sa.Column('language', sa.String(32), nullable=True))
    op.add_column(
        'documents',
        sa.Column('processing_profile', sa.String(20), nullable=False, server_default='full'),
    )
    op.add_column(
        'document_images',
        sa.Column('category', sa.String(32), nullable=False, server_default=''),
    )
    op.add_column(
        'document_images',
        sa.Column('verbatim_text', sa.Text(), nullable=False, server_default=''),
    )
    op.add_column(
        'document_images',
        sa.Column('vision_language', sa.String(32), nullable=True),
    )


def downgrade() -> None:
    op.drop_column('document_images', 'vision_language')
    op.drop_column('document_images', 'verbatim_text')
    op.drop_column('document_images', 'category')
    op.drop_column('documents', 'processing_profile')
    op.drop_column('documents', 'language')
