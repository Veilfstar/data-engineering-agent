from datetime import date

import pytest

from platform_app.free_models import EMBEDDING_MODEL, PRIMARY_CHAT, VISION_JUDGE_MODEL, earliest_free_chat, require_free_model


def test_only_quota_covered_model_and_modality_pass():
    now = date(2026, 11, 26)
    assert require_free_model(PRIMARY_CHAT, "chat", today=now) == PRIMARY_CHAT
    with pytest.raises(ValueError, match="outside"):
        require_free_model("deepseek-v4-flash", "chat", today=now)
    with pytest.raises(ValueError, match="outside"):
        require_free_model(EMBEDDING_MODEL, "chat", today=now)


def test_expired_quota_is_rejected():
    with pytest.raises(ValueError, match="end date"):
        require_free_model(EMBEDDING_MODEL, "embedding", today=date(2026, 11, 30))


def test_chat_rollover_only_selects_unexpired_free_models():
    assert earliest_free_chat(today=date(2026, 11, 30)) == PRIMARY_CHAT
    assert earliest_free_chat(today=date(2026, 12, 1)) == "deepseek-v4.1-flash"
    assert earliest_free_chat(today=date(2026, 11, 30), exhausted=PRIMARY_CHAT) == "deepseek-v4.1-flash"
    assert earliest_free_chat(today=date(2027, 2, 14)) is None


def test_free_omni_can_use_text_and_vision_with_the_same_expiry():
    now = date(2026, 12, 1)
    assert require_free_model(VISION_JUDGE_MODEL, "chat", today=now) == VISION_JUDGE_MODEL
    assert require_free_model(VISION_JUDGE_MODEL, "vision", today=now) == VISION_JUDGE_MODEL
    assert earliest_free_chat(today=now, exhausted="deepseek-v4.1-flash") == VISION_JUDGE_MODEL
    with pytest.raises(ValueError, match="end date"):
        require_free_model(VISION_JUDGE_MODEL, "chat", today=date(2026, 12, 17))
