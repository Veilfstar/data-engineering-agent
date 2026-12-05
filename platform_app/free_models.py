"""Bailian models covered by the user's confirmed stop-at-quota settings."""

from datetime import date, datetime, timedelta, timezone
import os

BASE_URL = "https://dashscope.aliyuncs.com/compatible-mode/v1"
NATIVE_URL = "https://dashscope.aliyuncs.com/api/v1"
PRIMARY_CHAT = "qwen3.8-max-0902"
EXHAUSTED_SETTING = "BAILIAN_EXHAUSTED_CHAT_MODELS"
EMBEDDING_MODEL = "qwen3.7-text-embedding-flash"
RERANK_MODEL = "qwen3.7-text-rerank"
VISION_JUDGE_MODEL = "qwen3.8-omni-flash"
FREE_MODELS = {
    EMBEDDING_MODEL: (("embedding",), date(2026, 11, 30)),
    RERANK_MODEL: (("rerank",), date(2026, 11, 30)),
    PRIMARY_CHAT: (("chat",), date(2026, 12, 1)),
    "deepseek-v4.1-flash": (("chat",), date(2026, 12, 13)),
    VISION_JUDGE_MODEL: (("vision", "chat"), date(2026, 12, 17)),
    "deepseek-v4.1-flash-1017": (("chat",), date(2027, 1, 17)),
    "kimi-k3.1-pro": (("chat",), date(2027, 2, 2)),
    "qwen4-max": (("chat",), date(2027, 2, 14)),
}


def free_quota_date():
    return datetime.now(timezone(timedelta(hours=8))).date()


def earliest_free_chat(*, today=None, exhausted=None):
    today = today or free_quota_date()
    exhausted = {name.strip() for name in (exhausted if exhausted is not None else
                 os.environ.get(EXHAUSTED_SETTING, "")).split(",")}
    eligible = [
        (end_date, model) for model, (tasks, end_date) in FREE_MODELS.items()
        if "chat" in tasks and today < end_date and model not in exhausted
    ]
    return min(eligible)[1] if eligible else None


def require_free_model(model, task, *, today=None):
    today = today or free_quota_date()
    eligibility = FREE_MODELS.get(model)
    if eligibility is None or task not in eligibility[0]:
        raise ValueError(f"Model is outside the confirmed Bailian free quota for {task}: {model}")
    if today >= eligibility[1]:
        raise ValueError(f"Skip the model at or after its configured quota end date: {model}")
    return model


async def require_datus_free_target(client):
    response = await client.get("/api/v1/models")
    response.raise_for_status()
    data = response.json().get("data") or {}
    target = next((
        item for item in data.get("models", [])
        if item["provider"] == "custom" and item["id"] == "bailian_free"
    ), None)
    if data.get("current_model") != "custom/bailian_free" or not target:
        raise ValueError("Datus is not using the approved Bailian free model")
    return require_free_model(target.get("model"), "chat")
