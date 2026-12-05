"""Exercise only the explicitly covered Bailian free models."""

import json

import httpx

from platform_app import store
from platform_app.free_models import (
    BASE_URL, EMBEDDING_MODEL, NATIVE_URL, PRIMARY_CHAT, RERANK_MODEL, require_free_model,
)
from platform_app.lever import WORKSPACE


def check_response(response, model):
    if not response.is_success:
        try:
            data = response.json()
            code = data.get("code") or data.get("error", {}).get("code")
        except (ValueError, AttributeError):
            code = None
        raise RuntimeError(f"{model}: HTTP {response.status_code}, code={code}")
    data = response.json()
    if data.get("model", model) != model:
        raise RuntimeError(f"Provider returned an unexpected model for {model}")
    return data


def main():
    key = store.setting("DASHSCOPE_API_KEY")
    if not key:
        raise SystemExit("DASHSCOPE_API_KEY is missing")
    documents = ["SQL 用于查询关系数据库。", "鲸鱼是海洋哺乳动物。"]
    cases = [
        ("embedding", EMBEDDING_MODEL, f"{BASE_URL}/embeddings", {"input": documents}),
        ("rerank", RERANK_MODEL, f"{NATIVE_URL}/services/rerank/text-rerank/text-rerank", {
            "input": {"query": "哪种语言用于查询数据库？", "documents": documents},
            "parameters": {"top_n": 2, "return_documents": False},
        }),
        ("chat", PRIMARY_CHAT, f"{BASE_URL}/chat/completions", {
            "messages": [{"role": "user", "content": "Calculate 2 + 3 with the calculator tool."}],
            "tools": [{"type": "function", "function": {
                "name": "calculator", "description": "Add two integers",
                "parameters": {"type": "object", "properties": {
                    "a": {"type": "integer"}, "b": {"type": "integer"},
                }, "required": ["a", "b"]},
            }}],
            "tool_choice": "auto", "enable_thinking": False, "max_tokens": 160,
        }),
    ]
    results = []
    with httpx.Client(headers={"Authorization": f"Bearer {key}"}, timeout=35) as client:
        for task, model, url, payload in cases:
            result = {"task": task, "model": model}
            try:
                require_free_model(model, task)
                data = check_response(client.post(url, json={"model": model, **payload}), model)
                if task == "embedding":
                    vectors = [item["embedding"] for item in data["data"]]
                    if len(vectors) != len(documents) or not vectors[0] or len(vectors[0]) != len(vectors[1]):
                        raise ValueError("Unexpected embedding shape")
                    result["dimensions"] = len(vectors[0])
                elif task == "rerank":
                    ranks = data.get("output", data)["results"]
                    if [item["index"] for item in ranks] != [0, 1]:
                        raise ValueError("Database document did not rank first")
                    result["indices"] = [item["index"] for item in ranks]
                else:
                    calls = data["choices"][0]["message"].get("tool_calls", [])
                    if not calls or calls[0]["function"]["name"] != "calculator":
                        raise ValueError("Chat did not emit the requested function call")
                    result["tool"] = "calculator"
                result.update(status="PASSED", usage=data.get("usage"))
            except (RuntimeError, ValueError, KeyError, httpx.RequestError) as exc:
                result.update(status="FAILED", error=str(exc))
            results.append(result)
            print(json.dumps(result, ensure_ascii=False))
    WORKSPACE.mkdir(parents=True, exist_ok=True)
    (WORKSPACE / "bailian_free_verification.json").write_text(
        json.dumps(results, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
    )
    raise SystemExit(any(result["status"] != "PASSED" for result in results))


if __name__ == "__main__":
    main()
