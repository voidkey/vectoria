"""Lightweight document-progress pub/sub bus (Redis-backed, fail-open).

Workers publish a tiny wake-up ping on ``vectoria:doc:{doc_id}:events`` whenever
a document's status, image_status, or vision progress changes. The SSE endpoint
(``GET /v1/knowledgebases/{kb_id}/documents/{doc_id}/events``) subscribes to
that channel so clients receive sub-100ms updates instead of polling PostgreSQL
every second.

When Redis is not configured or temporarily unreachable, both publish and
subscribe fail open cleanly: publishers become no-ops and the SSE endpoint
falls back to lightweight periodic DB reads without surfacing errors.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import AsyncIterator, Sequence

from config import get_settings

logger = logging.getLogger(__name__)

_CHANNEL_PREFIX = "vectoria:doc:"
_CHANNEL_SUFFIX = ":events"

_pub_client = None
_last_redis_err_ts: float = 0.0
_REDIS_RETRY_COOLDOWN = 30.0


def doc_event_channel(doc_id: str) -> str:
    return f"{_CHANNEL_PREFIX}{doc_id}{_CHANNEL_SUFFIX}"


def _redis_url() -> str:
    raw = get_settings().redis_url
    if hasattr(raw, "get_secret_value"):
        raw = raw.get_secret_value()
    return (raw or "").strip()


async def _get_pub_client():
    """Return a lazily initialized async Redis client for publishing, or None."""
    global _pub_client, _last_redis_err_ts  # noqa: PLW0603
    url = _redis_url()
    if not url:
        return None
    if _pub_client is not None:
        return _pub_client
    if _last_redis_err_ts and (time.monotonic() - _last_redis_err_ts) < _REDIS_RETRY_COOLDOWN:
        return None
    try:
        import redis.asyncio as aioredis
        _pub_client = aioredis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=1.5,
            socket_timeout=1.5,
        )
        return _pub_client
    except Exception:
        _last_redis_err_ts = time.monotonic()
        logger.debug("events: failed to create redis publisher", exc_info=True)
        return None


async def publish_doc_event(doc_id: str, event: str = "updated") -> None:
    """Best-effort wake-up notification for SSE listeners watching ``doc_id``."""
    global _pub_client, _last_redis_err_ts  # noqa: PLW0603
    if not doc_id:
        return
    client = await _get_pub_client()
    if client is None:
        return
    try:
        payload = json.dumps({"doc_id": doc_id, "event": event})
        await client.publish(doc_event_channel(doc_id), payload)
    except Exception:
        _last_redis_err_ts = time.monotonic()
        _pub_client = None
        logger.debug("events: redis publish failed for doc=%s (fail-open)", doc_id, exc_info=True)


async def wait_for_doc_wakeups(
    doc_id: str,
    *,
    poll_fallback_seconds: float = 2.0,
) -> AsyncIterator[str]:
    """Yield a trigger string whenever ``doc_id`` may have changed.

    Uses Redis Pub/Sub when available for near-instant wake-ups, and also
    yields a periodic ``"tick"`` every ``poll_fallback_seconds`` as a safety
    net (and full fallback when Redis is unavailable) so missed pub/sub
    messages can never stall an SSE stream.
    """
    url = _redis_url()
    client = None
    pubsub = None
    if url:
        try:
            import redis.asyncio as aioredis
            client = aioredis.from_url(
                url,
                decode_responses=True,
                socket_connect_timeout=1.5,
                socket_timeout=None,
            )
            pubsub = client.pubsub(ignore_subscribe_messages=True)
            await pubsub.subscribe(doc_event_channel(doc_id))
        except Exception:
            logger.debug("events: redis subscribe unavailable for doc=%s; using poll fallback", doc_id, exc_info=True)
            if pubsub is not None:
                try:
                    await pubsub.close()
                except Exception:
                    pass
                pubsub = None
            if client is not None:
                try:
                    await client.aclose()
                except Exception:
                    pass
                client = None

    try:
        while True:
            if pubsub is not None:
                try:
                    msg = await asyncio.wait_for(
                        pubsub.get_message(ignore_subscribe_messages=True, timeout=poll_fallback_seconds),
                        timeout=poll_fallback_seconds + 0.5,
                    )
                    if msg and msg.get("type") == "message":
                        yield "pubsub"
                    else:
                        yield "tick"
                except asyncio.TimeoutError:
                    yield "tick"
                except Exception:
                    logger.debug("events: redis pubsub error for doc=%s; degrading to poll", doc_id, exc_info=True)
                    try:
                        await pubsub.close()
                    except Exception:
                        pass
                    pubsub = None
                    yield "tick"
            else:
                await asyncio.sleep(poll_fallback_seconds)
                yield "tick"
    finally:
        if pubsub is not None:
            try:
                await pubsub.unsubscribe(doc_event_channel(doc_id))
                await pubsub.close()
            except Exception:
                pass
        if client is not None:
            try:
                await client.aclose()
            except Exception:
                pass


async def wait_for_docs_wakeups(
    doc_ids: Sequence[str],
    *,
    poll_fallback_seconds: float = 2.0,
) -> AsyncIterator[str | None]:
    """Yield a changed ``doc_id`` (from Redis Pub/Sub) or ``None`` (periodic tick).

    Multiplexes up to dozens of document event channels onto a single Redis
    Pub/Sub connection so KB-level SSE streams never open multiple connections.
    Fails open to periodic ``None`` ticks when Redis is unconfigured or errors.
    """
    channels = [doc_event_channel(did) for did in doc_ids if did]
    if not channels:
        return

    url = _redis_url()
    client = None
    pubsub = None
    if url:
        try:
            import redis.asyncio as aioredis
            client = aioredis.from_url(
                url,
                decode_responses=True,
                socket_connect_timeout=1.5,
                socket_timeout=None,
            )
            pubsub = client.pubsub(ignore_subscribe_messages=True)
            await pubsub.subscribe(*channels)
        except Exception:
            logger.debug(
                "events: redis multi-subscribe unavailable (%d docs); using poll fallback",
                len(channels), exc_info=True,
            )
            if pubsub is not None:
                try:
                    await pubsub.close()
                except Exception:
                    pass
                pubsub = None
            if client is not None:
                try:
                    await client.aclose()
                except Exception:
                    pass
                client = None

    try:
        while True:
            if pubsub is not None:
                try:
                    msg = await asyncio.wait_for(
                        pubsub.get_message(ignore_subscribe_messages=True, timeout=poll_fallback_seconds),
                        timeout=poll_fallback_seconds + 0.5,
                    )
                    if msg and msg.get("type") == "message":
                        changed_id: str | None = None
                        raw_data = msg.get("data")
                        if isinstance(raw_data, str):
                            try:
                                parsed = json.loads(raw_data)
                                if isinstance(parsed, dict) and parsed.get("doc_id"):
                                    changed_id = str(parsed["doc_id"])
                            except Exception:
                                changed_id = None
                        yield changed_id
                    else:
                        yield None
                except asyncio.TimeoutError:
                    yield None
                except Exception:
                    logger.debug("events: redis multi-pubsub error; degrading to poll", exc_info=True)
                    try:
                        await pubsub.close()
                    except Exception:
                        pass
                    pubsub = None
                    yield None
            else:
                await asyncio.sleep(poll_fallback_seconds)
                yield None
    finally:
        if pubsub is not None:
            try:
                await pubsub.close()
            except Exception:
                pass
        if client is not None:
            try:
                await client.aclose()
            except Exception:
                pass


async def close_events() -> None:
    """Close the shared Redis publisher on app/worker shutdown."""
    global _pub_client  # noqa: PLW0603
    if _pub_client is not None:
        try:
            await _pub_client.aclose()
        except Exception:
            pass
        _pub_client = None
