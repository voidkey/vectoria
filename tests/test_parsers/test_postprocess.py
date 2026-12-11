"""Unit tests for deterministic post-parse cleaning, canonical image anchoring,
structured sections IR, document profiling, and budget-aware context packing.
"""
from parsers.image_ref import ImageRef
from parsers.postprocess import (
    clean_markdown,
    compute_document_profile,
    extract_sections,
    pack_context,
    rewrite_image_anchors,
)


def test_clean_markdown_strips_paddle_html_and_converts_simple_table():
    raw = (
        '<div style="text-align: center;"><h1>Q4 Revenue Report</h1></div>\n\n'
        '<table><tr><th>Quarter</th><th>Revenue</th></tr>'
        '<tr><td>Q3</td><td>$12.5M</td></tr>'
        '<tr><td>Q4</td><td>$18.2M (+45.6%)</td></tr></table>\n\n'
        '<span>Strong growth in 2026.</span><br/>Second line.\n\n'
        '第 1 页 / 共 10 页\n\n'
        '```html\n<div class="keep-me">code sample</div>\n```'
    )
    cleaned = clean_markdown(raw, source_type="file")
    assert "<div" not in cleaned.split("```")[0]
    assert "<span" not in cleaned
    assert "| Quarter | Revenue |" in cleaned
    assert "| Q4 | $18.2M (+45.6%) |" in cleaned
    assert "第 1 页" not in cleaned
    # Code block must stay untouched
    assert '<div class="keep-me">code sample</div>' in cleaned


def test_clean_markdown_trims_wechat_boilerplate_tail_but_keeps_in_body_mention():
    raw = (
        "# 为什么内容平台都重视留存\n\n"
        "很多公众号会在文末写“点击上方蓝字关注”，但真正的留存靠内容质量。\n\n"
        "数据显示，2025年完播率提升了 32.5%，远高于行业均值。\n\n"
        "结论是聚焦核心叙事结构，避免无效铺垫。\n\n"
        "点击上方蓝字关注我们\n"
        "点个在看，转发分享给朋友\n"
        "阅读原文"
    )
    cleaned = clean_markdown(raw, source_type="url")
    # In-body mention survives
    assert "很多公众号会在文末写" in cleaned
    # Trailing CTA lines are removed
    assert not cleaned.endswith("阅读原文")
    assert "点个在看" not in cleaned


def test_clean_markdown_plain_text_mode():
    raw = (
        "---\ntitle: Demo\n---\n"
        "# 开场标题\n\n"
        "这是**重点数字** 14.8%，见 [来源](https://example.com)。\n\n"
        "![](image://0)\n\n"
        "- 要点一\n- 要点二\n"
    )
    plain = clean_markdown(raw, plain_text=True)
    assert "---" not in plain
    assert "**" not in plain
    assert "https://example.com" not in plain
    assert "image://0" not in plain
    assert "开场标题" in plain
    assert "重点数字 14.8%" in plain
    assert "要点一" in plain


def test_rewrite_image_anchors_maps_matched_refs_in_order():
    refs = [
        ImageRef(name="img_a.png", mime="image/png", _factory=lambda: b""),
        ImageRef(name="img_b.jpg", mime="image/jpeg", _factory=lambda: b""),
    ]
    md = (
        "# Intro\n\n"
        "![Sales chart](imgs/img_a.png)\n\n"
        "Body text.\n\n"
        "![](imgs/img_b.jpg)\n\n"
        "![External](https://cdn.example.com/other.png)"
    )
    out = rewrite_image_anchors(md, refs)
    assert "![Sales chart](image://0)" in out
    assert "![](image://1)" in out
    assert "![External](https://cdn.example.com/other.png)" in out


def test_rewrite_image_anchors_strips_dropped_local_refs_only():
    refs = [
        ImageRef(name="slide_000_img_0.png", mime="image/png", _factory=lambda: b""),
    ]
    md = (
        "## Slide 1: Overview\n\n"
        "![](slide_000_img_0.png)\n"
        "![](slide_000_img_1.png)\n\n"
        "![External](https://cdn.example.com/keep.png)"
    )
    out = rewrite_image_anchors(md, refs, dropped_names={"slide_000_img_1.png"})
    assert "![](image://0)" in out
    assert "slide_000_img_1.png" not in out
    assert "![External](https://cdn.example.com/keep.png)" in out


def test_extract_sections_folds_pptx_notes_and_binds_images():
    md = (
        "# Product Deck\n\n"
        "## Slide 1: Market Size\n\n"
        "TAM reached $42B in 2025.\n\n"
        "![](image://0)\n\n"
        "### Notes\n\n"
        "Emphasize the 28% YoY acceleration here.\n\n"
        "## Slide 2: Architecture\n\n"
        "Three-tier pipeline.\n\n"
        "### Notes\n\n"
        "Walk through ingest, vision, and context packing."
    )
    images = [
        {"index": 0, "width": 1200, "height": 800, "category": "chart", "vision_status": "completed"},
        {"index": 1, "width": 1200, "height": 800, "category": "diagram", "vision_status": "completed", "page": 2},
    ]
    sections = extract_sections(md, images)
    # Deck H1 + 2 slides (Notes folded onto slides, not separate sections)
    slide_sections = [s for s in sections if s["slide_number"] is not None]
    assert len(slide_sections) == 2
    assert slide_sections[0]["slide_number"] == 1
    assert "28% YoY" in slide_sections[0]["speaker_notes"]
    assert slide_sections[0]["image_indexes"] == [0]
    assert slide_sections[1]["slide_number"] == 2
    assert "Walk through ingest" in slide_sections[1]["speaker_notes"]
    assert slide_sections[1]["image_indexes"] == [1]


def test_compute_document_profile_detects_language_shape_and_notes():
    ja_md = (
        "# AI動画制作の最新トレンド\n\n"
        "2026年の市場規模は120億円を突破し、前年比35%増となりました。"
        "多くのクリエイターが自動構成ツールを活用しています。"
    )
    prof_ja = compute_document_profile(ja_md, source="trend.md")
    assert prof_ja["detected_language"] == "ja"
    assert prof_ja["content_shape"] == "prose"
    assert prof_ja["numeric_fact_count"] >= 2
    assert prof_ja["estimated_spoken_seconds"] > 0
    assert prof_ja["vision_status"] == "none"
    # While async image ingestion is still pending (0 rows yet), vision_status must stay pending
    prof_pending = compute_document_profile(ja_md, source="trend.md", image_status="pending")
    assert prof_pending["vision_status"] == "pending"

    # Image-heavy (picture book / carousel) detection
    imgs = [
        {"index": i, "width": 1000, "height": 1000, "category": "illustration", "vision_status": "completed"}
        for i in range(6)
    ] + [
        {"index": 6, "width": 300, "height": 300, "category": "qrcode", "vision_status": "completed"}
    ]
    prof_img = compute_document_profile("小猫去森林探险的故事梗概。", source="book.pdf", images=imgs)
    assert prof_img["content_shape"] == "image_heavy"
    assert prof_img["image_summary"]["usable"] == 6
    assert prof_img["image_summary"]["decorative"] == 1
    assert prof_img["vision_status"] == "completed"


def test_pack_context_query_sections_and_structured_digest():
    sections = []
    for i in range(1, 7):
        topic = "AI 推理芯片与算力成本" if i == 5 else f"常规业务模块 {i}"
        body = (f"本节详细讨论{topic}，2025年成本下降 62%，吞吐提升 4.5倍。" * 25)
        sections.append(f"## 第{i}章 {topic}\n\n{body}\n\n![](image://{i - 1})")
    long_md = "# 年度行业深度报告\n\n" + "\n\n".join(sections)

    images = [
        {"index": i, "width": 1200, "height": 800, "category": "chart", "vision_status": "completed"}
        for i in range(6)
    ] + [
        {"index": 6, "width": 300, "height": 300, "category": "qrcode", "vision_status": "completed"}
    ]

    # 1. Query-targeted packing should select Section 5 even though it's past 8000 chars!
    packed_q = pack_context(
        long_md, max_chars=2200, query="AI 推理芯片算力成本", images=images, exclude_decorative=True,
    )
    assert packed_q["strategy"] == "query_sections"
    assert packed_q["truncated"] is True
    assert packed_q["returned_chars"] <= 2200
    assert "AI 推理芯片" in packed_q["content"]
    # Decorative QR code (index 6) excluded; image 4 (section 5) included
    kept_idxs = [im["index"] for im in packed_q["images"]]
    assert 4 in kept_idxs
    assert 6 not in kept_idxs

    # 2. No-query digest should preserve BOTH intro (ch 1) and conclusion (ch 6)
    packed_d = pack_context(
        long_md, max_chars=2400, query=None, images=images, exclude_decorative=True,
    )
    assert packed_d["strategy"] == "structured_digest"
    assert packed_d["returned_chars"] <= 2400
    assert "## Document Outline" in packed_d["content"]
    assert "第1章" in packed_d["content"]
    assert "第6章" in packed_d["content"]
    assert 6 not in [im["index"] for im in packed_d["images"]]

    # 3. Unmatched query falls back to structured_digest (preserves intro + conclusion)
    packed_miss = pack_context(
        long_md, max_chars=2400, query="completely unrelated quantum unicorn xyz",
        images=images, exclude_decorative=True,
    )
    assert packed_miss["strategy"] == "structured_digest"
    assert "第1章" in packed_miss["content"]
    assert "第6章" in packed_miss["content"]


def test_extract_sections_empty_filtered_images_leaves_no_dangling_index():
    """When exclude_decorative filters out every image (images=[]), sections
    must not keep dangling image_indexes pointing to excluded images."""
    md = "## Slide 1: Cover\n\nWelcome!\n\n![](image://0)\n"
    secs = extract_sections(md, images=[])
    assert len(secs) == 1
    assert secs[0]["image_indexes"] == []


def test_pack_context_many_sections_never_chops_conclusion_and_scores_notes_and_vision():
    # 35 sections with tight 2500-char budget: structured_digest must keep
    # BOTH Chapter 1 (intro) AND Chapter 35 (conclusion) intact.
    chaps = [
        f"## Chapter {i}: Topic {i}\n\n"
        + (f"Section {i} reports metric {i * 3}% growth across region {i}. " * 6)
        + f"\n\n![](image://{i - 1})"
        for i in range(1, 36)
    ]
    md = "# Mega Report\n\n" + "\n\n".join(chaps)
    packed = pack_context(md, max_chars=2500, query=None)
    assert packed["strategy"] == "structured_digest"
    assert packed["returned_chars"] <= 2500
    assert "Chapter 1:" in packed["content"]
    assert "Chapter 35:" in packed["content"]

    # Query targeting text ONLY present in an image's verbatim_text / description
    # (not in slide body) must still select the right slide section!
    deck = "\n\n".join(
        f"## Slide {i}: Highlights {i}\n\nOverview paragraph for slide {i}.\n\n![](image://{i - 1})\n\n"
        + ("### Notes\n\nEmphasize the unique PhotonX-9000 benchmark.\n" if i == 12 else "")
        for i in range(1, 20)
    )
    deck_imgs = [
        {
            "index": i - 1,
            "width": 800,
            "height": 600,
            "category": "chart",
            "vision_status": "completed",
            "description": "Quarterly margin chart" if i != 15 else "Latency drops 88% on QuantumCore-Z chip",
            "verbatim_text": "QuantumCore-Z: 0.4ms" if i == 15 else "",
        }
        for i in range(1, 20)
    ]
    hit_vision = pack_context(deck, max_chars=1200, query="QuantumCore-Z latency", images=deck_imgs)
    assert hit_vision["strategy"] == "query_sections"
    assert "Slide 15" in hit_vision["content"]

    hit_notes = pack_context(deck, max_chars=1200, query="PhotonX-9000 benchmark", images=deck_imgs)
    assert hit_notes["strategy"] == "query_sections"
    assert "Slide 12" in hit_notes["content"]


def test_clean_markdown_linear_time_on_adversarial_unclosed_fences_and_tables():
    """Unclosed code fences and HTML tables must not trigger O(N^2) regex backtracking."""
    import time

    adversarial = ("```\nhello\n" * 2000) + ("<table><tr><td>x" * 2000)
    t0 = time.monotonic()
    out = clean_markdown(adversarial)
    elapsed = time.monotonic() - t0
    assert elapsed < 1.0, f"clean_markdown took {elapsed:.2f}s on adversarial input"
    assert out
