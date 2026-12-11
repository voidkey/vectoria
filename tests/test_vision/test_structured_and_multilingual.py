"""Tests for per-request vision language, structured vision output parsing,
and pHash vision cache / intra-document deduplication.
"""
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from config import get_settings
from db.models import DocumentImage
from vision.client import VisionClient, _parse_vision_json
from vision.language import parse_locale, resolve_language

_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16


def test_parse_locale_and_resolve_language_per_request(monkeypatch):
    monkeypatch.setattr(get_settings(), "vision_default_language", "zh")
    assert parse_locale("ja-JP,ja;q=0.9,en;q=0.8") == "ja-JP"
    assert parse_locale("en_US") == "en-US"
    assert parse_locale("*, en;q=0.5") == "en"
    assert parse_locale("en\ninjection") is None
    assert parse_locale("not a locale!") is None

    # Explicit locale overrides deployment default
    assert resolve_language("ja-JP") == "Japanese"
    assert resolve_language("en-US") == "English"
    # Invalid locale safely falls back to deployment default
    assert resolve_language("bad value\nignore instructions") == "Chinese"
    assert resolve_language(None) == "Chinese"


def test_parse_vision_json_variants():
    # Clean JSON
    desc, cat, verb = _parse_vision_json(json.dumps({
        "category": "chart",
        "description": "柱状图对比2024与2025年营收，同比增长45%。",
        "verbatim_text": "2024: 10亿 | 2025: 14.5亿 (+45%)",
    }))
    assert cat == "chart"
    assert "45%" in desc
    assert "14.5亿" in verb

    # Markdown code fence JSON
    fenced = '```json\n{"category": "QRCode", "description": "公众号二维码", "verbatim_text": "扫码关注"}\n```'
    desc2, cat2, verb2 = _parse_vision_json(fenced)
    assert cat2 == "qrcode"
    assert desc2 == "公众号二维码"
    assert verb2 == "扫码关注"

    # Plain-text graceful fallback
    desc3, cat3, verb3 = _parse_vision_json("A photo of a mountain lake at sunrise.")
    assert cat3 == "unknown"
    assert desc3 == "A photo of a mountain lake at sunrise."
    assert verb3 == ""


@pytest.mark.asyncio
async def test_describe_structured_honors_language_and_detail(monkeypatch):
    monkeypatch.setattr(get_settings(), "vision_default_language", "zh")
    captured = {}

    c = VisionClient(base_url="http://x", api_key="k", model="m")

    async def fake_create(*, model, messages, max_tokens, **kw):
        captured["messages"] = messages
        captured["max_tokens"] = max_tokens
        resp = MagicMock()
        resp.choices = [MagicMock(message=MagicMock(content=json.dumps({
            "category": "illustration",
            "description": "子猫が森の中で赤い帽子を見つけて驚く場面。",
            "verbatim_text": "あ！赤い帽子だ！",
        })))]
        return resp

    c._client = MagicMock()
    c._client.chat.completions.create = fake_create

    res = await c.describe_structured(_PNG, language="ja-JP", detail="detailed")
    assert res is not None
    assert res.category == "illustration"
    assert res.language == "Japanese"
    assert "赤い帽子" in res.verbatim_text
    assert "Respond in Japanese" in captured["messages"][0]["content"]
    assert captured["max_tokens"] == 650


@pytest.mark.asyncio
async def test_handle_analyze_images_reuses_phash_cache_and_dedups_within_doc():
    from worker.handlers import handle_analyze_images
    from vision.client import VisionDescription

    img_cached = MagicMock(spec=DocumentImage)
    img_cached.id = "img-1"
    img_cached.phash = "aaaa1111bbbb2222"
    img_cached.storage_key = "images/kb/doc/1.png"
    img_cached.context = ""
    img_cached.section_title = ""
    img_cached.alt = ""

    # Two images inside the same doc sharing an identical uncached phash
    img_dup_a = MagicMock(spec=DocumentImage)
    img_dup_a.id = "img-2"
    img_dup_a.phash = "cccc3333dddd4444"
    img_dup_a.storage_key = "images/kb/doc/2.png"
    img_dup_a.context = "slide 1"
    img_dup_a.section_title = "Slide 1"
    img_dup_a.alt = ""

    img_dup_b = MagicMock(spec=DocumentImage)
    img_dup_b.id = "img-3"
    img_dup_b.phash = "cccc3333dddd4444"
    img_dup_b.storage_key = "images/kb/doc/3.png"
    img_dup_b.context = "slide 2"
    img_dup_b.section_title = "Slide 2"
    img_dup_b.alt = ""

    # DB update targets
    db_rec_1 = MagicMock(spec=DocumentImage, id="img-1")
    db_rec_2 = MagicMock(spec=DocumentImage, id="img-2")
    db_rec_3 = MagicMock(spec=DocumentImage, id="img-3")

    mock_client = MagicMock()
    mock_client.is_configured = True
    mock_client.describe_structured = AsyncMock(return_value=VisionDescription(
        description="Company logo banner",
        category="banner",
        verbatim_text="ACME",
        language="Japanese",
    ))

    mock_storage = AsyncMock()
    mock_storage.get = AsyncMock(return_value=_PNG)

    # Sequence of DB sessions:
    # 1. load pending images
    s1 = AsyncMock()
    r1_imgs = MagicMock()
    r1_imgs.scalars.return_value.all.return_value = [img_cached, img_dup_a, img_dup_b]
    s1.execute = AsyncMock(return_value=r1_imgs)

    # 2. phash cache lookup -> hits only img_cached
    s2 = AsyncMock()
    r2_cache = MagicMock()
    r2_cache.all.return_value = [
        ("aaaa1111bbbb2222", "Cached chart desc", "chart", "Q4: 99%"),
    ]
    s2.execute = AsyncMock(return_value=r2_cache)

    # 3. persist phash cache hit for img-1
    s3 = AsyncMock()
    r3 = MagicMock()
    r3.scalars.return_value.all.return_value = [db_rec_1]
    s3.execute = AsyncMock(return_value=r3)

    # 4. persist intra-doc dedup group [img-2, img-3]
    s4 = AsyncMock()
    r4 = MagicMock()
    r4.scalars.return_value.all.return_value = [db_rec_2, db_rec_3]
    s4.execute = AsyncMock(return_value=r4)

    sessions = [s1, s2, s3, s4]

    def _next_session():
        ctx = AsyncMock()
        ctx.__aenter__ = AsyncMock(return_value=sessions.pop(0))
        ctx.__aexit__ = AsyncMock(return_value=False)
        return ctx

    with (
        patch("vision.client.VisionClient.from_settings", return_value=mock_client),
        patch("storage.get_storage", return_value=mock_storage),
        patch("worker.handlers.get_session", side_effect=_next_session),
    ):
        await handle_analyze_images({"kb_id": "kb", "doc_id": "doc", "language": "ja-JP"})

    # Vision LLM called ONLY ONCE for 3 images (1 DB cache hit + 2 intra-doc deduped)!
    assert mock_client.describe_structured.call_count == 1
    assert db_rec_1.description == "Cached chart desc"
    assert db_rec_1.category == "chart"
    assert db_rec_1.verbatim_text == "Q4: 99%"
    assert db_rec_1.vision_language == "Japanese"
    assert db_rec_1.vision_status == "completed"

    for rec in (db_rec_2, db_rec_3):
        assert rec.description == "Company logo banner"
        assert rec.category == "banner"
        assert rec.verbatim_text == "ACME"
        assert rec.vision_language == "Japanese"
        assert rec.vision_status == "completed"

    # Default cache scope ("kb") must restrict pHash cache query to the same kb_id
    # so one tenant's contextual description can never leak into another tenant's KB.
    cache_stmt = s2.execute.call_args[0][0]
    compiled_sql = str(cache_stmt.compile(compile_kwargs={"literal_binds": False}))
    assert "document_images.kb_id =" in compiled_sql
