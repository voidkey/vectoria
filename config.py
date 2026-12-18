from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from typing import Literal
from functools import lru_cache


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # LLM
    openai_base_url: str = "https://api.openai.com/v1"
    openai_api_key: SecretStr = SecretStr("")
    llm_model: str = "gpt-4o"

    # Embedding (falls back to LLM settings if not set)
    embedding_base_url: str = ""
    embedding_api_key: SecretStr = SecretStr("")
    embedding_model: str = "text-embedding-3-small"
    embedding_dimensions: int = 1536
    embedding_batch_size: int = 4

    @property
    def effective_embedding_base_url(self) -> str:
        return self.embedding_base_url or self.openai_base_url

    @property
    def effective_embedding_api_key(self) -> str:
        key = self.embedding_api_key.get_secret_value()
        return key if key else self.openai_api_key.get_secret_value()

    # Vector store — pgvector is the only supported backend; removed
    # the chroma enum option in W6-6 because no chroma adapter was
    # ever implemented (vectorstore/ has only pgvector.py + base.py).
    database_url: SecretStr = SecretStr("postgresql+asyncpg://postgres:postgres@localhost/vectoria")

    # Object storage
    storage_type: str = "s3"
    s3_endpoint: str = "http://localhost:9000"
    s3_region: str = ""
    s3_access_key: str = "minioadmin"
    s3_secret_key: SecretStr = SecretStr("minioadmin")
    s3_bucket: str = "vectoria"
    s3_addressing_style: str = "auto"  # auto|virtual|path
    s3_presign_expires: int = 3600
    # TTL (seconds) for presigned PUT upload URLs (direct-upload path).
    # Deliberately short and separate from the download-oriented
    # s3_presign_expires: an upload URL is a short-lived write credential.
    s3_presign_upload_expires: int = 600

    # Parse engine
    default_parse_engine: str = "auto"

    # Hard cap on parsed document content (characters). Anything larger is
    # rejected with 413 before splitting/embedding to avoid OOM — the splitter
    # and embedding pipeline hold the full content in memory and fan out into
    # many intermediate copies.
    max_content_chars: int = 5_000_000

    # Chunking knobs. Chunks are what gets embedded + indexed and also
    # what the LLM receives as retrieval context. Defaults are tuned
    # for mixed CJK/Latin content at 1024 chars — large enough to
    # carry a paragraph's worth of context but still under the
    # embedding model's token limits at the char-to-token expansion
    # ratio typical of CJK.
    splitter_chunk_size: int = 1024
    splitter_chunk_overlap: int = 64

    # Hard cap on raw upload size (bytes). Rejected at the HTTP entry before
    # the file is buffered in memory.
    max_upload_bytes: int = 50 * 1024 * 1024

    # Hard cap on PDF page count. The byte cap above doesn't catch
    # "small file, many pages" — a 19 MB scanned PDF can hide 1000+
    # pages that mineru can't OCR within its 120 s per-call timeout,
    # burning 3 retries × 120 s of GPU time before fallback. Rejecting
    # at upload (after pypdfium2 reads the xref, ~ms) costs nothing.
    # 200 covers the long tail of business documents (reports, slide
    # exports, manuals); larger inputs should be split or routed via
    # a dedicated long-doc pipeline.
    max_pdf_pages: int = 200

    # Hard cap on PPTX slide count. Same shape of attack as PDF —
    # text-only slides compress small but each slide still pays the
    # full per-slide parse + image-extraction + vision cost. Counting
    # is a zip directory listing, no XML parse, microseconds.
    max_pptx_slides: int = 200

    # Per-parse wall-clock timeout (seconds). Parsers run in a subprocess
    # pool; after this timeout the worker is terminated so a stuck convert()
    # can't block the API thread indefinitely.
    parser_timeout: float = 120.0

    # Whether heavy parsers run in a subprocess pool. Defaults on for prod
    # isolation; tests that rely on in-process patching (mocking
    # DocumentConverter etc.) flip this off via monkeypatch.
    parser_isolation: bool = True

    # --- Phase 1 ingest-quality knobs -----------------------------------
    # Min extracted content length (chars, post-.strip()) for a document
    # to count as "non-empty". Shorter → fail (or image_only rescue if
    # a structured-source URL handler flagged allow_image_only=True and
    # image_urls is non-empty). Rule is strict-less-than, so a value
    # exactly equal to this threshold passes.
    min_content_chars: int = 50

    # Cap on number of image URLs any URL handler will carry per
    # document. Set to a large number (e.g. 9999) to effectively disable.
    url_image_cap: int = 50

    # Comma-separated domain suffixes that are unreachable from this deployment
    # region and should fast-fail immediately. Default empty = no effect in any
    # environment. Set e.g. "wikipedia.org" for deployments behind a firewall
    # that blocks certain domains.
    # Env var: UNREACHABLE_DOMAINS (no prefix; pydantic-settings reads it directly).
    unreachable_domains: str = ""

    # When True, reject uploads whose magic-byte-sniffed MIME family
    # does NOT match the claimed file extension. When False, log +
    # metric but let the upload through (safe rollback during rollout).
    strict_mime_check: bool = True

    # POST /documents/{file,url}?wait=true polls the Document row for up
    # to this many seconds before returning so backward-compat clients
    # can still receive content in the response body. Past the timeout
    # we return whatever state the Document is in — queued is a valid
    # outcome for clients that didn't opt in.
    ingest_wait_timeout_seconds: float = 30.0
    ingest_wait_poll_interval_seconds: float = 0.25

    # MinerU remote API
    mineru_api_url: str = ""
    mineru_backend: str = "pipeline"
    mineru_language: str = "ch"
    # Breaker: open after N consecutive 5xx/timeout/network failures; stay
    # open for reset_timeout seconds, then probe with one request.
    mineru_breaker_threshold: int = 5
    mineru_breaker_reset_timeout: float = 300.0

    # PaddleOCR-VL remote API (PDF primary; MinerU stays as fallback B).
    # Both URL and key required; either being empty makes the parser
    # advertise unavailable so the registry falls straight through to
    # mineru. Gateway accepts JSON+base64 PDF (see docs in
    # ``parsers/paddle_parser.py``).
    paddle_api_url: str = ""
    paddle_api_key: SecretStr = SecretStr("")
    # Wall-clock per VL call (s). VL gateway's own ceiling is 600 s;
    # we stay close to that — long PDFs (~50-200 pages) routinely sit
    # at 60-90 s, and a 120 s client-side cut (the value MinerU uses)
    # would prematurely fail them when the gateway is still working.
    paddle_timeout: float = 600.0
    # Per-process cap on concurrent VL requests. Single-card GPU
    # serializes; >3 concurrent on image-heavy PDFs has been observed
    # to drop connections (see VL gateway docs §5). Multi-worker hosts
    # get N × ceiling; tune at worker count level.
    paddle_concurrency: int = 3
    paddle_breaker_threshold: int = 5
    paddle_breaker_reset_timeout: float = 300.0
    # Optional file relay for deployments far from the Paddle gateway.
    # POSTing inline base64 over a long (e.g. cross-continent) link is
    # slow and timeout-prone; with a relay configured, the parser
    # uploads the PDF to this S3-compatible bucket and sends the
    # gateway a presigned download URL instead. Point the endpoint at
    # an accelerated domain near the app, and the (optional) download
    # endpoint at the regional domain near the gateway. Relay objects
    # are deleted after each call; add a 1-day bucket lifecycle rule as
    # backstop. All empty = relay off, wire format unchanged.
    paddle_relay_endpoint: str = ""
    paddle_relay_download_endpoint: str = ""  # defaults to endpoint
    paddle_relay_region: str = ""
    paddle_relay_access_key: str = ""
    paddle_relay_secret_key: SecretStr = SecretStr("")
    paddle_relay_bucket: str = ""
    paddle_relay_addressing_style: str = "virtual"
    paddle_relay_prefix: str = "paddle-relay/"
    # Presign TTL must cover semaphore + gateway queue wait, not just
    # the download itself — the gateway fetches when the job starts.
    paddle_relay_url_expires: int = 3600

    # Vision LLM (for image description + vision-native parser)
    vision_base_url: str = ""
    vision_api_key: SecretStr = SecretStr("")
    vision_model: str = "gpt-4o"
    # Retried once when the primary model is unavailable (404, "offline"
    # 400, 429, 5xx). Empty = no fallback.
    vision_fallback_model: str = ""
    # Send ``enable_thinking: false`` for hybrid-reasoning models (Qwen3.5+)
    # so they answer directly. Off by default: providers that don't know
    # the parameter (e.g. OpenAI) reject it.
    vision_disable_thinking: bool = False
    # Default output language for vision results when a request doesn't
    # specify one. "zh" preserves the original Chinese behavior; overseas
    # deployments set VISION_DEFAULT_LANGUAGE=en (per-request locale is the
    # primary driver there).
    vision_default_language: str = "zh"
    # Tenant boundary for pHash-based vision description reuse:
    #   "kb"       — reuse only within the same knowledge base (default, strict isolation)
    #   "owner"    — reuse across KBs owned by the same authenticated uid (never unowned/cross-user)
    #   "document" — intra-document deduplication only (no DB cache lookup)
    vision_phash_cache_scope: Literal["document", "kb", "owner"] = "kb"
    vision_breaker_threshold: int = 5
    vision_breaker_reset_timeout: float = 300.0
    # Rough per-call USD cost estimate, used by the cost counter and
    # daily-budget guardrail. Real cost depends on tokens; a flat
    # estimate is a small, conservative approximation. Adjust per
    # vendor: gpt-4o-mini ≈ 0.005, gpt-4o ≈ 0.02, qwen-vl ≈ 0.002.
    vision_cost_per_call_usd: float = 0.005
    # Soft daily budget. When today's accumulated estimated spend
    # crosses this, vision-native parser advertises is_available()=False
    # and registry falls back to ocr-native (rapidocr). 0 = no cap.
    # Per-process state — multi-worker hosts get N×budget effective
    # ceiling, conservative tune accordingly.
    vision_daily_budget_usd: float = 0.0

    # Longest audio accepted by either ASR engine; longer uploads fail
    # permanently with CONTENT_TOO_LARGE. 2 h matches the Volcengine flash
    # endpoint's per-request ceiling. 0 = no cap.
    max_audio_seconds: int = 7200

    # Volcengine ASR for audio uploads (``parsers/asr_parser.py``). Auth is
    # either the new-console API key, or the old-console app key + access
    # token; with neither set, audio uploads have no engine and fail.
    volc_asr_url: str = (
        "https://openspeech.bytedance.com/api/v3/auc/bigmodel/recognize/flash"
    )
    volc_asr_api_key: SecretStr = SecretStr("")
    volc_asr_app_key: str = ""
    volc_asr_access_key: SecretStr = SecretStr("")
    volc_asr_resource_id: str = "volc.bigasr.auc_turbo"
    # Covers the upload plus recognition of up to 2 h of audio.
    volc_asr_timeout: float = 600.0
    volc_asr_concurrency: int = 2
    volc_asr_breaker_threshold: int = 5
    volc_asr_breaker_reset_timeout: float = 300.0

    # OpenAI-compatible ASR (``parsers/openai_asr_parser.py``): second in
    # the audio chain after volc-asr. Empty base URL disables it.
    openai_asr_base_url: str = ""
    openai_asr_api_key: SecretStr = SecretStr("")
    openai_asr_model: str = "whisper-1"
    # Request verbose_json segment timestamps. gpt-4o-* transcribe models
    # reject verbose_json — set false for those.
    openai_asr_timestamps: bool = True
    # Audio is cut into pieces of this length to stay under the ~25 MB
    # per-request cap (20 min of 32 kbps MP3 ≈ 4.8 MB).
    openai_asr_segment_seconds: int = 1200
    # Per request (one piece), and for the transcode step.
    openai_asr_timeout: float = 300.0
    openai_asr_concurrency: int = 2
    openai_asr_breaker_threshold: int = 5
    openai_asr_breaker_reset_timeout: float = 300.0

    # Embedding reliability. Threshold is higher than mineru/vision because
    # the embedder already retries internally with backoff; the breaker is
    # the last resort when retries can't drain the outage.
    embedding_breaker_threshold: int = 10
    embedding_breaker_reset_timeout: float = 60.0

    # Security
    # Single static key, kept for existing deployments; it authenticates as
    # the service named "default".
    api_key: SecretStr = SecretStr("")
    # Named service keys, e.g. API_KEYS='{"backend": "...", "ops": "..."}'.
    # One key per calling service, so a leaked key can be revoked alone and
    # logs show which service made a call. Coexists with ``api_key``.
    api_keys: dict[str, SecretStr] = {}
    cors_origins: list[str] = []
    # Serve /docs, /redoc and /openapi.json. Disable on internet-facing deploys.
    api_docs_enabled: bool = True

    # KBs created before ownership was recorded have no owner. While True,
    # JWT callers may still reach them by id (each access is logged so
    # owners can be backfilled); set False once backfill is done.
    kb_legacy_unowned_access: bool = True

    # Explicit gate for "no auth configured" mode. When both ``api_key``
    # and ``jwt_secret`` are empty, ``verify_auth`` lets everything
    # through — convenient for local dev but dangerous in prod if a
    # sed mistake wipes the .env secrets. Default ``False`` means that
    # combination instead raises 503 at request time so the leak is
    # loud. Flip to ``True`` only in dev / CI.
    allow_unauthenticated: bool = False

    # JWT auth (optional; enables X-Authorization-Token and Authorization: Bearer
    # alongside X-API-Key). Must match the signing secret/algorithm of whatever
    # service issues the tokens.
    jwt_secret: SecretStr = SecretStr("")
    # Restricted to HMAC algorithms; rejects `none` and other algos at load time.
    jwt_algorithm: Literal["HS256", "HS384", "HS512"] = "HS256"
    # Issuers accepted on incoming tokens. A token
    # must carry one of these as ``iss``; a missing ``iss`` is rejected. Empty
    # means issuer is not checked — a startup warning says so.
    jwt_valid_issuers: list[str] = []
    # Older single-value spelling of the above. Vectoria only verifies tokens,
    # so this always meant "accepted issuer"; used when jwt_valid_issuers is empty.
    jwt_issuer: str = ""
    # Clock drift tolerated between the token issuer and this host for
    # exp / iat / nbf (default 30s). Without it a verifier whose clock
    # runs slightly behind rejects freshly issued tokens ("iat in the future").
    jwt_leeway_seconds: int = 30

    def effective_jwt_issuers(self) -> list[str]:
        if self.jwt_valid_issuers:
            return list(self.jwt_valid_issuers)
        return [self.jwt_issuer] if self.jwt_issuer else []

    def named_api_keys(self) -> dict[str, str]:
        """All configured service keys by name; the legacy ``api_key`` is
        ``default``. Empty values are dropped."""
        keys = {name: v.get_secret_value() for name, v in self.api_keys.items()}
        legacy = self.api_key.get_secret_value()
        if legacy:
            keys.setdefault("default", legacy)
        return {name: v for name, v in keys.items() if v}

    # RAG pipeline toggles
    # Query rewrite: ``eval/reports/baseline-2026-04-22.json`` showed
    # the LLM rewriter drops CJK hit@1 from 0.70 → 0.55 on real
    # philosophy-text queries; 5/20 queries miss entirely with
    # rewrite on. Leaving the knob in place for opt-in experimentation
    # (short queries / English traffic may behave differently) but
    # the default is off.
    enable_query_rewrite: bool = False
    enable_reranker: bool = False
    reranker_base_url: str = ""

    # RAG write side. When False, parsed documents are NOT embedded/indexed
    # into pgvector — text + image extraction still run, so documents stay
    # fully usable via GET /documents/{id}. /query returns 503 because there
    # is no maintained index to serve. Default True preserves existing behavior.
    enable_indexing: bool = True

    # Observability
    # Port the worker process binds for prometheus_client stdlib HTTP server.
    # API exposes /metrics on the main uvicorn port via fastapi-instrumentator,
    # so this only applies to worker pods. Intentionally different from the
    # default API port (8001 in scripts/deploy-host.sh) so host-mode deploys
    # don't collide — override in K8s if 9001 is needed elsewhere.
    worker_metrics_port: int = 9001

    # Redis URL for distributed state (rate-limit token buckets today;
    # shared circuit-breaker state / dedupe caches as future use cases).
    # SecretStr so password-bearing URLs (``redis://:pw@host:6379/0``)
    # don't show up in debug dumps or error traces.
    redis_url: SecretStr = SecretStr("redis://localhost:6379/0")

    # URL fetch hardening (S2)
    url_page_fetch_rate: int = 1          # tokens per window, per-host page pacing
    url_page_fetch_per: int = 2           # window seconds (=> ~0.5 req/s/host)
    url_block_cooldown_seconds: int = 900  # anti-bot cooldown per domain (15 min)
    url_max_redirects: int = 5
    max_url_response_bytes: int = 50 * 1024 * 1024  # 50 MiB — aligned with max_upload_bytes so URL-fetched PDFs aren't capped tighter than uploads

    # --- Website capture (site_capture kind) ----------------------------
    capture_render_timeout: float = 30.0          # page.goto wall-clock (s)
    capture_settle_ms: int = 1500                 # post-load settle for late hydration
    # Auto-scroll before capture: marketing sites reveal below-fold content on
    # scroll (IntersectionObserver / lazy images), so a static full-page shot is
    # blank without walking the page first. 0 steps disables scrolling.
    capture_scroll_step_frac: float = 0.8         # viewport fraction per scroll step
    capture_scroll_step_ms: int = 350             # settle per step (reveal + lazy load)
    capture_scroll_max_steps: int = 60            # guard against infinitely-growing pages
    capture_networkidle_timeout: float = 8.0      # best-effort network settle on top of `load` (s)
    capture_img_wait_ms: int = 5000               # cap on waiting for lazy images during prepare
    capture_section_settle_ms: int = 350          # settle after scrolling to each scroll position
    capture_max_screenshots: int = 10             # max scroll-position strips (reference cap 20)
    capture_viewport_width: int = 1280
    capture_viewport_height: int = 800
    capture_max_asset_bytes: int = 25 * 1024 * 1024   # per non-image binary (video/lottie/woff2)
    capture_asset_catalog_cap: int = 200          # max URL-only media catalog entries (after dedup)
    capture_video_cap: int = 20                   # max DOM video descriptors
    # Phase 7 video manifest (ported from the reference media capture): two-layer
    # (network + DOM) discovery -> manifest at all quality levels; direct-ext bodies
    # (skip HLS .m3u8 / DASH .mpd / blob / data) downloaded only when quality==full,
    # bounded by a count cap AND a cumulative wall-clock budget so a throttled host
    # or many large clips can't stall the capture.
    capture_max_videos: int = 6                    # max distinct videos in the manifest
    capture_max_video_downloads: int = 3           # max bodies actually downloaded
    capture_max_video_bytes: int = 75 * 1024 * 1024
    capture_video_download_budget_s: float = 180.0  # cumulative download wall-clock cap (s)
    # Phase 3 asset-download parity. SVGs come from the already-extracted markup
    # (no fetch); catalog images are fetched via SSRF-checked fetch_asset_bytes.
    # Phase 8 lottie (ported from the reference media capture /
    # renderLottiePreviews): discover multiple lottie sources (DOM + .lottie/.json
    # links), download + dotLottie-unzip up to capture_max_lotties, dedup by content
    # hash, emit lottie-manifest.json, and render best-effort mid-frame previews (skip
    # a lottie larger than capture_max_lottie_bytes for preview — CDP message limit).
    capture_max_lotties: int = 10
    capture_max_lottie_bytes: int = 2 * 1024 * 1024
    # Phase 8 SVG contact sheet: cap on captured SVGs rasterized (best-effort) into
    # the SVG contact sheet via the live browser page.
    capture_max_svg_sheet: int = 60
    capture_max_svgs: int = 30                    # max page SVGs stored to assets/svgs/
    capture_max_catalog_images: int = 40          # logged safety cap; context filters do the real gating
    capture_min_image_bytes: int = 10000          # min-size gate for raster catalog images (junk/spacer filter)
    capture_min_svg_bytes: int = 200              # min SVG markup length to bother storing
    capture_max_screenshot_height: int = 20000    # clamp full-page height (DoS guard)
    # Bounded site-font face download (Phase 4, ported from the reference
    # downloadAndRewriteFonts): per-family and total caps keep Google-Fonts-style
    # 20+ unicode-range subsets from bloating the capture. Latin subsets prioritized.
    capture_max_fonts_per_family: int = 6         # MAX_FONTS_PER_FAMILY
    capture_max_total_fonts: int = 30             # MAX_TOTAL_FONTS
    capture_color_delta_e: float = 10.0           # ΔE (CIE76) color-cluster merge threshold
    # Path to a deployment-provided JSON font catalog [{family,slug,css_url,weights}]
    # used to reuse a downstream CDN font instead of re-storing. Empty = matching
    # off (every font downloaded to our S3). Private/deployment data — never
    # committed; keep the OSS default empty.
    font_catalog_path: str = ""

    # Inbound rate limits (per principal, per minute). Principal = JWT
    # sub/uid, else hashed X-API-Key, else client IP (XFF-aware). Set to
    # 0 to disable a limiter without redeploying — kill-switch during
    # incident response. These are PER-END-USER caps (tokens carry a distinct
    # sub per user), sized as burst ceilings against scripted/CLI abuse —
    # normal interactive users never approach them. They do NOT cap aggregate
    # load across users (N users = N×limit); aggregate/GPU protection is a
    # separate concern. kb_create matches doc_ingest because the deployment
    # creates one KB per document (KB-per-doc), so KB creation is as frequent
    # as ingest. Retune via env without redeploy.
    ratelimit_kb_create_per_min: int = 20
    ratelimit_doc_ingest_per_min: int = 20
    # Storing an edited rendition costs one object-storage PUT and one
    # UPDATE — no parse, no embedding — so it can run looser than ingest.
    # It gets its own bucket rather than sharing doc_ingest's so a
    # downstream batch re-upload campaign can't starve normal ingestion.
    ratelimit_doc_edit_per_min: int = 60
    # /query is the most expensive endpoint (embedding + 1-2 LLM calls +
    # rerank per request); capped tightest. 0 disables (kill-switch).
    ratelimit_query_per_min: int = 15

    # Worker runtime limits
    # RSS self-kill threshold in bytes. When a worker's resident memory
    # exceeds this between tasks, it exits cleanly and K8s restarts it.
    # 0 disables the check (dev default — no /proc on macOS anyway).
    # Production recommendation: 2 GiB, leaving headroom under a 4 GiB
    # container limit to absorb one more large task before OOM-killer hits.
    worker_rss_limit_bytes: int = 0

    # Comma-separated list of ``task_type`` values this worker instance
    # will consume from the queue. Empty = accept all task types (default).
    # Drives multi-deployment sharding: e.g. ``WORKER_QUEUES=url_render``
    # in one K8s Deployment, everything-else in another — same image, same
    # code, different env.
    worker_queues: str = ""

    # Maximum number of tasks this worker process will execute concurrently
    # on its asyncio event loop. Default 1 preserves strict serial execution;
    # set to 2–8 for I/O-bound workloads (remote MinerU/VLM/ASR/embedding
    # calls) so a slow external HTTP request never blocks lightweight tasks.
    worker_concurrency: int = Field(default=1, ge=1, le=32)


@lru_cache
def get_settings() -> Settings:
    return Settings()
