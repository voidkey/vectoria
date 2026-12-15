import logging
from contextlib import asynccontextmanager
from importlib.metadata import version, PackageNotFoundError

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator

from api.auth import auth_config_warnings, require_api_key, verify_auth
from api.kb_access import authorize_kb
from api.errors import AppError, ErrorCode, error_meta
from api.middleware import RequestIdMiddleware, RequestIdFilter
from api.routes.analyze import router as analyze_router
from api.routes.captures import router as captures_router
from api.routes.debug import router as debug_router
from api.routes.documents import router as docs_router
from api.routes.edited import router as edited_router
from api.routes.events import router as events_router
from api.routes.health import router as health_router
from api.routes.images import router as images_router
from api.routes.knowledgebase import router as kb_router
from api.routes.query import router as query_router
from config import get_settings
# Importing the metrics module registers every metric in the default
# collector at import time — keep this import even if unused here so the
# /metrics scrape reports them from process start, not after the first
# observation.
import infra.metrics  # noqa: F401

settings = get_settings()

try:
    _VERSION = version("vectoria")
except PackageNotFoundError:
    _VERSION = "0.1.0"


def _log_parser_config() -> None:
    """One-line summary of external parser routing on startup.

    Cross-region misconfigurations (overseas worker pointing at a CN
    mineru endpoint, etc.) cause silent quality degradation that's
    hard to debug from alerts alone. Logging the resolved endpoints
    once at boot makes it grep-able from ``docker logs`` immediately.
    No secrets are emitted — only the URL host:port and model name.
    """
    log = logging.getLogger("vectoria.startup")
    cfg = get_settings()
    paddle = cfg.paddle_api_url or "(unset → falls back to mineru)"
    mineru = cfg.mineru_api_url or "(unset → falls back to pdfium)"
    vision = cfg.vision_base_url or "(unset → image uploads use ocr-native)"
    budget = cfg.vision_daily_budget_usd
    log.info(
        "parser config: paddle=%s | mineru=%s | vision=%s model=%s | "
        "vision_budget=$%s/day (per-call ~$%s)",
        paddle, mineru, vision, cfg.vision_model,
        budget if budget else "uncapped", cfg.vision_cost_per_call_usd,
    )
    for warning in auth_config_warnings():
        log.warning("auth config: %s", warning)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage shared resources: startup → yield → shutdown."""
    _log_parser_config()
    yield
    # Shutdown: close vectorstore connection pool and event publisher
    from infra.events import close_events
    from vectorstore.pgvector import close_pool
    await close_events()
    await close_pool()


# --- Structured logging ---
_log_format = "%(asctime)s %(levelname)s [%(request_id)s] %(name)s: %(message)s"
logging.basicConfig(level=logging.INFO, format=_log_format)
logging.getLogger().handlers[0].addFilter(RequestIdFilter())

app = FastAPI(
    title="Vectoria", version=_VERSION, root_path="/vectoria", lifespan=lifespan,
    # Interactive docs and the schema map the whole API; turn off where the
    # service is internet-facing (API_DOCS_ENABLED=false).
    docs_url="/docs" if settings.api_docs_enabled else None,
    redoc_url="/redoc" if settings.api_docs_enabled else None,
    openapi_url="/openapi.json" if settings.api_docs_enabled else None,
)

# --- Middleware ---
app.add_middleware(RequestIdMiddleware)

# --- Prometheus metrics ---
# Exposes GET /metrics (served at /vectoria/metrics behind the reverse proxy
# because of root_path). The endpoint is not wrapped by verify_auth since it
# sits at app-level, not inside an auth-gated router — scrape from the cluster
# network and restrict access with a NetworkPolicy in prod.
Instrumentator(
    should_group_status_codes=False,
    should_ignore_untemplated=True,
    excluded_handlers=["/metrics", "/health.*"],
).instrument(app).expose(app, endpoint="/metrics", include_in_schema=False)

# --- CORS ---
if settings.cors_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_methods=["*"],
        allow_headers=["*"],
    )

# --- Public routes (no auth, no version prefix) ---
app.include_router(health_router)

# --- Protected routes (require JWT or API key when configured) ---
# Every /knowledgebases/{kb_id}/... route also checks KB ownership.
_kb_auth = [Depends(verify_auth), Depends(authorize_kb)]
_service_only = [Depends(require_api_key)]

app.include_router(analyze_router, prefix="/v1", dependencies=_service_only)
app.include_router(kb_router, prefix="/v1", dependencies=_kb_auth)
app.include_router(docs_router, prefix="/v1", dependencies=_kb_auth)
app.include_router(events_router, prefix="/v1", dependencies=_kb_auth)
app.include_router(query_router, prefix="/v1", dependencies=_kb_auth)
app.include_router(images_router, prefix="/v1", dependencies=_kb_auth)
app.include_router(edited_router, prefix="/v1", dependencies=_kb_auth)
app.include_router(captures_router, prefix="/v1", dependencies=_kb_auth)
app.include_router(debug_router, prefix="/v1", dependencies=_service_only)


logger = logging.getLogger(__name__)


@app.exception_handler(AppError)
async def app_error_handler(request: Request, exc: AppError):
    meta = error_meta(exc.code)
    content = {
        # ``error_code`` mirrors ``code`` so this upload-reject path and the
        # GET-document poll path (DocumentDetailResponse.error_code) expose
        # the same field name. ``code`` kept for back-compat. See contract §2.
        "code": exc.code,
        "error_code": exc.code,
        "detail": exc.detail,
        "retryable": meta.retryable if meta else None,
        "suggested_action": meta.action.value if meta else None,
    }
    if exc.error_data is not None:
        content["error_data"] = exc.error_data
    return JSONResponse(
        status_code=exc.status_code,
        content=content,
        headers=exc.headers,
    )


# All error responses carry ``error_code`` mirroring ``code`` — the frontend
# keys on ``error_code`` for every failure, so these non-AppError paths must
# expose it too, not just the upload-reject AppError handler. See contract §2.
@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=422,
        content={
            "code": ErrorCode.VALIDATION_ERROR,
            "error_code": ErrorCode.VALIDATION_ERROR,
            "detail": str(exc),
        },
    )


@app.exception_handler(HTTPException)
async def http_error_handler(request: Request, exc: HTTPException):
    return JSONResponse(
        status_code=exc.status_code,
        content={"code": exc.status_code, "error_code": exc.status_code, "detail": exc.detail},
    )


@app.exception_handler(Exception)
async def unhandled_error_handler(request: Request, exc: Exception):
    logger.exception("Unhandled error")
    return JSONResponse(
        status_code=500,
        content={
            "code": ErrorCode.INTERNAL_ERROR,
            "error_code": ErrorCode.INTERNAL_ERROR,
            "detail": "Internal server error",
        },
    )


@app.get("/")
async def root():
    return {"service": "vectoria", "version": _VERSION}
