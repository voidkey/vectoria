"""Metadata-only PDF inspection for upload-time gates.

Reads just enough of a PDF (header + xref + page tree root) to count
pages — no rendering, no OCR. Uses pypdfium2, already a project
dependency for the lightweight fallback parser; ``len(PdfDocument)``
returns once the cross-reference table is parsed, which is fast even
for multi-hundred-page docs (~ms, not seconds).

Kept as a separate module from ``mime_sniff`` because the inspections
are conceptually distinct: MIME sniff gates "is this even a PDF",
this gates "is the PDF reasonable to ingest" — and we may grow the
latter (encrypted PDF detection, form/JS detection, ...) over time.
"""
from __future__ import annotations

import io
import logging

logger = logging.getLogger(__name__)


def count_pdf_pages(raw: bytes) -> int | None:
    """Return the page count of a PDF, or ``None`` if it can't be loaded.

    Fail-open by design: a malformed PDF that pypdfium2 chokes on isn't
    this gate's problem — the downstream parser chain will surface a
    parse error if appropriate. The gate only exists to reject *valid*
    PDFs whose page count exceeds policy, so a load failure must not
    short-circuit the pipeline.
    """
    try:
        import pypdfium2 as pdfium
    except ImportError:
        # Defensive — pypdfium2 is required by parsers/pdfium_parser,
        # but a slim deployment that drops it shouldn't break uploads.
        logger.warning("pypdfium2 unavailable; skipping pdf page-count gate")
        return None
    try:
        pdf = pdfium.PdfDocument(io.BytesIO(raw))
    except Exception:
        logger.debug("pdf page-count load failed (corrupt PDF?)", exc_info=True)
        return None
    try:
        return len(pdf)
    finally:
        pdf.close()


def is_pdf_encrypted(raw: bytes) -> bool:
    """Return True iff ``raw`` is a password-protected PDF.

    Fail-open on non-PDF / corrupt / unreadable bytes (returns False) so
    malformed uploads keep falling through to downstream parser handling.
    Only returns True when PDFium explicitly reports ``FPDF_ERR_PASSWORD``.
    """
    if not raw:
        return False
    try:
        import pypdfium2 as pdfium
        import pypdfium2.raw as pdfium_raw
    except ImportError:
        return False
    try:
        pdf = pdfium.PdfDocument(io.BytesIO(raw))
    except pdfium.PdfiumError as exc:
        err_code = getattr(exc, "err_code", None)
        if err_code == pdfium_raw.FPDF_ERR_PASSWORD:
            return True
        if "password" in str(exc).lower():
            return True
        return False
    except Exception:
        return False
    pdf.close()
    return False


def is_pdf_corrupted(raw: bytes) -> bool:
    """Return True when ``raw`` is a structurally corrupt/unreadable PDF.

    Returns False for valid PDFs, password-protected PDFs (handled separately
    as ``FILE_ENCRYPTED``), or when pypdfium2 is unavailable.
    """
    if not raw:
        return True
    try:
        import pypdfium2 as pdfium
        import pypdfium2.raw as pdfium_raw
    except ImportError:
        return False
    try:
        pdf = pdfium.PdfDocument(io.BytesIO(raw))
    except pdfium.PdfiumError as exc:
        err_code = getattr(exc, "err_code", None)
        if err_code == pdfium_raw.FPDF_ERR_PASSWORD or "password" in str(exc).lower():
            return False
        return True
    except Exception:
        return True
    pdf.close()
    return False
