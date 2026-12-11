"""Process-wide Prometheus metric definitions.

Metric *definitions* live here; *observations* (``.inc()`` / ``.observe()``)
happen at their call sites: worker loop, parsers, circuit breakers, etc.
Defining them centrally prevents duplicate-registration errors when both
the API and worker import a shared helper module that touches metrics.

Buckets are tuned for this workload:
  - task/parse durations span a few seconds (embedding batch) to minutes
    (large PDF + MinerU), so we cover 0.1 s .. 10 min.
  - external-API latency is usually sub-second but can block for a full
    read-timeout on hung MinerU, so the upper bucket reaches 120 s.
"""
import time
from contextlib import asynccontextmanager

from prometheus_client import Counter, Gauge, Histogram, start_http_server

# ---------------------------------------------------------------------------
# USE — worker process state
# ---------------------------------------------------------------------------

WORKER_RSS_BYTES = Gauge(
    "vectoria_worker_rss_bytes",
    "Worker process resident set size in bytes (sampled per task loop).",
)

WORKER_RSS_KILLS = Counter(
    "vectoria_worker_rss_kills_total",
    "Worker self-exits triggered by RSS exceeding the configured limit.",
)

WORKER_RSS_LIMIT_BYTES = Gauge(
    "vectoria_worker_rss_limit_bytes",
    "Configured RSS self-kill threshold (bytes). 0 when disabled. "
    "Exported at worker startup so the 'near-limit' alert has a real "
    "threshold to compare vectoria_worker_rss_bytes against.",
)

WORKER_TASKS_INFLIGHT = Gauge(
    "vectoria_worker_tasks_inflight",
    "Tasks currently being processed by this worker (0 or 1 under current serial model).",
)

# ---------------------------------------------------------------------------
# Task lifecycle (business)
# ---------------------------------------------------------------------------

_TASK_BUCKETS = (0.1, 0.5, 1, 5, 10, 30, 60, 120, 300, 600)

TASK_DURATION_SECONDS = Histogram(
    "vectoria_task_duration_seconds",
    "Wall-clock time spent in worker handler per task.",
    labelnames=("task_type", "status"),
    buckets=_TASK_BUCKETS,
)

TASK_TOTAL = Counter(
    "vectoria_tasks_total",
    "Tasks processed by the worker, labelled by outcome.",
    labelnames=("task_type", "status"),  # status ∈ {completed, failed, dead}
)

QUEUE_DEPTH = Gauge(
    "vectoria_queue_depth",
    "Pending tasks in the queue (sampled periodically).",
    labelnames=("task_type",),
)

QUEUE_OLDEST_AGE_SECONDS = Gauge(
    "vectoria_queue_oldest_age_seconds",
    "Age in seconds of the oldest pending task, per task type.",
    labelnames=("task_type",),
)

QUEUE_DEAD_TASKS = Gauge(
    "vectoria_queue_dead_tasks",
    "One series per dead task (status='dead', i.e. max_attempts exhausted). "
    "Value is always 1 — the count of dead tasks is the number of active series. "
    "Labels carry enough context (task_id, source) to decide requeue-vs-delete "
    "from the alert alone. Cardinality is bounded by how many dead tasks an "
    "operator has yet to clear — typically < 10.",
    labelnames=("task_type", "task_id", "source"),
)

# ---------------------------------------------------------------------------
# External dependencies (reliability)
# ---------------------------------------------------------------------------

_EXT_BUCKETS = (0.05, 0.1, 0.5, 1, 2, 5, 10, 30, 60, 120)

EXTERNAL_API_CALLS = Counter(
    "vectoria_external_api_calls_total",
    "Calls to external services (MinerU, Vision LLM, embedding API, ...).",
    labelnames=("api", "status"),  # api ∈ {mineru, vision, embedding, ...}
)

EXTERNAL_API_DURATION_SECONDS = Histogram(
    "vectoria_external_api_duration_seconds",
    "Latency of external service calls.",
    labelnames=("api",),
    buckets=_EXT_BUCKETS,
)

CIRCUIT_STATE = Gauge(
    "vectoria_circuit_state",
    "Circuit breaker state: 0=closed, 1=half_open, 2=open.",
    labelnames=("name",),
)

CIRCUIT_TRANSITIONS = Counter(
    "vectoria_circuit_transitions_total",
    "Circuit breaker state transitions.",
    labelnames=("name", "to_state"),
)

# ---------------------------------------------------------------------------
# Parser internals
# ---------------------------------------------------------------------------

PARSE_DURATION_SECONDS = Histogram(
    "vectoria_parse_duration_seconds",
    "Wall-clock time spent in parser.parse().",
    labelnames=("engine", "status"),  # status ∈ {ok, error, timeout, circuit_open}
    buckets=_TASK_BUCKETS,
)

PARSE_EMPTY_TOTAL = Counter(
    "vectoria_parse_empty_total",
    "Parses that returned empty / whitespace-only content despite no "
    "exception. Different from ``status=error`` in parse_duration — "
    "these completed cleanly but produced nothing useful (scanned "
    "PDFs without OCR, corrupt Office files, CAPTCHA-blocked URLs).",
    labelnames=("engine",),
)

PARSE_FALLBACK_TOTAL = Counter(
    "vectoria_parse_fallback_total",
    "Per-attempt engine fallbacks in handle_parse_document — bumped "
    "once when a successful parse used a different engine than the "
    "one bound at upload time, after one or more dep-level failures "
    "(network timeout, breaker open). Use it to spot patterns like "
    "'mineru keeps falling back to pdfium' which signals the upstream "
    "link health is degrading even though the user-facing pipeline is "
    "still completing docs.",
    labelnames=("from_engine", "to_engine"),
)

PARSE_REPAIRS_TOTAL = Counter(
    "vectoria_parse_repairs_total",
    "Pre-parse package repairs applied to malformed inputs (e.g. WPS "
    "Office writing dangling image rels in .docx). Bumped once per "
    "repair action — a file with 3 broken rels reports 3. Use it to "
    "track which producer quirks are showing up in production so we "
    "know where to invest sanitizer coverage next.",
    # kind ∈ {dangling_image_rel, ...future kinds}
    labelnames=("engine", "kind"),
)

VISION_COST_USD_TOTAL = Counter(
    "vectoria_vision_cost_usd_total",
    "Estimated USD spend on Vision LLM API calls (per-call estimate "
    "from settings.vision_cost_per_call_usd × call count). The "
    "estimate is rough — real cost depends on tokens — but the "
    "counter is monotonic and good enough for budget alerting and "
    "spend trending. Used by the daily-budget guardrail in "
    "vision/budget.py to disable vision-native parser when the "
    "soft cap is reached.",
    labelnames=("purpose",),  # describe | parse  — keep cardinality bounded
)

# ---------------------------------------------------------------------------
# Document lifecycle outcomes
# ---------------------------------------------------------------------------
# Counts documents by the state they settle in after the full ingest
# pipeline. Complements the task-level metrics: a task can complete
# successfully while its document ends up ``failed`` (empty content,
# oversized, parse exception). ``completed`` is the happy-path counter.

DOCUMENT_OUTCOMES = Counter(
    "vectoria_documents_total",
    "Documents by terminal outcome after the ingest pipeline.",
    labelnames=("outcome",),
    # outcome ∈ {
    #   completed        — indexed successfully
    #   empty_content    — parse returned nothing above threshold
    #   image_only       — body below threshold but image_urls present
    #                      and handler allowed image-only rescue;
    #                      status=completed, index_document skipped,
    #                      download_and_store_images still runs
    #   too_large        — content exceeded max_content_chars
    #   parse_error      — parser raised an exception
    #   indexing_error   — embedding / vector insert failed
    #   permanent        — content is permanently unresolvable (blacklisted /
    #                      anti-bot blocked / region-unreachable / bad cert);
    #                      no fallback, no retry, no dead-task alert
    # }
)

URL_IMAGES_TRUNCATED_TOTAL = Counter(
    "vectoria_url_images_truncated_total",
    "URL handler parses where the pre-cap image list exceeded "
    "url_image_cap, forcing truncation. Incremented once per parse, "
    "not once per dropped image.",
    labelnames=("handler",),  # generic, xhs, x, wechat
)

URL_IMAGES_DROPPED_TOTAL = Counter(
    "vectoria_url_images_dropped_total",
    "Images the URL handler gave up on, one per lost image. This is actual "
    "content loss: the image is never fetched or stored and the document "
    "still completes. Distinct from "
    "vectoria_ratelimit_checks_total{result=\"blocked\"}, which counts every "
    "blocked acquire attempt — including the ones that succeed on retry and "
    "lose nothing.",
    labelnames=("key", "reason"),  # key: CDN host; reason: rate_limit
)

UPLOAD_MIME_MISMATCH_TOTAL = Counter(
    "vectoria_upload_mime_mismatch_total",
    "Uploads where sniffed magic-byte family did not match the "
    "claimed file extension. Incremented in both strict and "
    "non-strict modes; in strict mode the upload is also rejected.",
    labelnames=("claimed_ext", "detected"),
)

UPLOAD_REJECTED_TOTAL = Counter(
    "vectoria_upload_rejected_total",
    "Uploads rejected at the API gate (4xx returned, no document row "
    "created). Distinct from UPLOAD_MIME_MISMATCH_TOTAL which counts "
    "sniff disagreements regardless of outcome — this counts actual "
    "rejections only. The filename / detected family / size land in "
    "the paired ``upload_rejected`` log line; only bounded labels go "
    "on the metric to keep cardinality safe.",
    # reason ∈ {mime_mismatch, too_large, too_many_pages, too_many_slides}
    # claimed_ext bucketed against EXT_FAMILIES; anything else → "other"
    labelnames=("reason", "claimed_ext"),
)

# ---------------------------------------------------------------------------
# Rate limiting (infra/ratelimit.py)
# ---------------------------------------------------------------------------

URL_BLOCK_COOLDOWN_TOTAL = Counter(
    "vectoria_url_block_cooldown_total",
    "Per-domain anti-bot cooldown events.",
    ["action"],  # marked | shortcircuit
)

RATELIMIT_CHECKS_TOTAL = Counter(
    "vectoria_ratelimit_checks_total",
    "Distributed rate-limit decisions labelled by outcome. "
    "allowed/blocked = shared Redis bucket decision; "
    "local_fallback = Redis down, degraded to per-process bucket; "
    "error = local fallback also failed (request was allowed to avoid "
    "deadlocking ingestion).",
    labelnames=("key", "result"),
    # result ∈ {allowed, blocked, local_fallback, error}
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_metrics_server_started = False


def start_metrics_server(port: int) -> None:
    """Start the prometheus_client stdlib HTTP server on the given port.

    Call this from worker entry points (workers have no FastAPI app to
    hang ``/metrics`` off of). Idempotent: only the first call binds;
    subsequent calls are no-ops.

    The API process does NOT use this — it exposes ``/metrics`` via the
    ``prometheus-fastapi-instrumentator`` on the main uvicorn port.
    """
    global _metrics_server_started  # noqa: PLW0603
    if _metrics_server_started:
        return
    start_http_server(port)
    _metrics_server_started = True


@asynccontextmanager
async def observe_parse(engine: str):
    """Record ``PARSE_DURATION_SECONDS`` around a ``parser.parse()`` call.

    Use as::

        async with observe_parse("mineru"):
            result = await parser.parse(...)

    Classifies the outcome automatically:
      * ``ok`` — clean exit
      * ``circuit_open`` — ``CircuitOpenError`` (downstream circuit tripped,
        distinct from parser/engine failure)
      * ``timeout`` — ``TimeoutError`` (isolation-pool wall-clock timeout;
        the subprocess is being recycled but the call is user-visible failure)
      * ``error`` — any other exception

    All statuses re-raise; this block only records and re-throws.
    """
    start = time.monotonic()
    status = "ok"
    try:
        yield
    except BaseException as exc:  # noqa: BLE001 — re-raised below
        # Lazy import: circuit_breaker imports this module at top-level
        # so we must avoid a circular import here.
        from infra.circuit_breaker import CircuitOpenError
        if isinstance(exc, CircuitOpenError):
            status = "circuit_open"
        elif isinstance(exc, TimeoutError):
            # Py 3.11+ unifies asyncio.TimeoutError and
            # concurrent.futures.TimeoutError under builtin TimeoutError,
            # so this single isinstance covers both isolation.py paths.
            status = "timeout"
        else:
            status = "error"
        raise
    finally:
        PARSE_DURATION_SECONDS.labels(engine=engine, status=status).observe(
            time.monotonic() - start
        )


# Every 401 the API hands out, by why. "Invalid or expired token" on the
# wire covers half a dozen different failures; without this a spike of
# 401s cannot be told apart from clients that simply let a token lapse.
AUTH_REJECTIONS = Counter(
    "vectoria_auth_rejections_total",
    "Requests rejected by authentication, by reason.",
    labelnames=("reason",),
    # reason ∈ {
    #   token_expired        — exp passed (normal: client should refresh)
    #   invalid_signature    — wrong secret / tampered / other env's token
    #   malformed_token      — not a decodable JWT
    #   invalid_issuer       — iss not in the accepted list
    #   missing_uid          — no usable uid claim
    #   wrong_token_type     — typ != access (e.g. a refresh token)
    #   invalid_api_key      — X-API-Key matches no service
    #   missing_credentials  — neither a token nor a key was sent
    # }
)
