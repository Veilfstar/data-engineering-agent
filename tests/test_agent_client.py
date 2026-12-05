import asyncio
import json

import httpx
import pytest

from platform_app.runtime.agent_client import DatusClient, assistant_sql, prediction_failure_category


@pytest.mark.parametrize("body, expected", [
    ("Draft:\n```sql\nSELECT 1\n```\nValidated.", "SELECT 1"),
    ("```sql\nSELECT 1\n```\n```sql\nSELECT 2\n```", None),
])
def test_assistant_sql_accepts_one_final_fenced_statement(tmp_path, body, expected):
    trace = tmp_path / "trace.jsonl"
    trace.write_text(json.dumps({"payload": {"payload": {
        "role": "assistant", "depth": 0, "content": [{"type": "markdown", "payload": {"content": body}}],
    }}}) + "\n", encoding="utf-8")
    assert assistant_sql(trace) == expected


@pytest.mark.parametrize("message, expected", [
    ("Provider error: Free quota exhausted.", "FREE_QUOTA_EXHAUSTED"),
    ("Model output was truncated at the output token limit (length).", "PREDICTION_OUTPUT_TOKEN_BUDGET"),
])
def test_prediction_failure_preserves_native_reason(tmp_path, message, expected):
    trace = tmp_path / "trace.jsonl"
    trace.write_text(json.dumps({"payload": {"payload": {"content": [
        {"type": "error", "payload": {"content": message}},
    ]}}}) + "\n", encoding="utf-8")
    assert prediction_failure_category([trace], ValueError()) == expected


def test_resume_after_incomplete_stream(tmp_path):
    paths = []

    def upstream(request):
        paths.append(request.url.path)
        assert request.headers["X-Datus-User-Id"] == "lever-validation"
        if request.url.path.endswith("/stream"):
            body = 'id: 1\nevent: session\ndata: {"session_id": "s1"}\n\n'
        else:
            assert request.read() == b'{"session_id":"s1","from_event_id":1}'
            body = 'id: 2\nevent: end\ndata: {\ndata: "session_id": "s1"}\n\n'
        return httpx.Response(200, text=body, headers={"Content-Type": "text/event-stream"})

    async def run():
        async with httpx.AsyncClient(base_url="http://datus", transport=httpx.MockTransport(upstream)) as client:
            return await DatusClient(client).run("lever-validation", "Inspect", "explore", tmp_path / "trace.jsonl")

    assert asyncio.run(run()).status == "COMPLETED"
    assert paths == ["/api/v1/chat/stream", "/api/v1/chat/resume"]


def test_context_paths_follow_native_request(tmp_path):
    def upstream(request):
        payload = json.loads(request.content)
        assert payload["table_paths"] == ["raw.requisition"]
        assert payload["sql_paths"] == ["reviewed_sql/example"]
        assert payload["metric_paths"] == ["requisitions/count"]
        assert payload["interactive"] is False
        assert "knowledge_paths" not in payload
        return httpx.Response(200, text='event: end\ndata: {"session_id":"s1"}\n\n',
                              headers={"Content-Type": "text/event-stream"})

    async def run():
        async with httpx.AsyncClient(base_url="http://datus", transport=httpx.MockTransport(upstream)) as client:
            return await DatusClient(client).run(
                "operator", "Inspect", "gen_sql", tmp_path / "trace.jsonl", table_paths=["raw.requisition"],
                sql_paths=["reviewed_sql/example"], metric_paths=["requisitions/count"],
                interactive=False,
            )

    assert asyncio.run(run()).status == "COMPLETED"


def test_open_stream_is_not_completion(tmp_path):
    transport = httpx.MockTransport(lambda request: httpx.Response(
        200, text='event: end\ndata: {"session_id": "s1"}\n',
        headers={"Content-Type": "text/event-stream"},
    ))

    async def run():
        async with httpx.AsyncClient(base_url="http://datus", transport=transport) as client:
            return await DatusClient(client).run("lever-validation", "Inspect", "explore", tmp_path / "trace.jsonl")

    assert asyncio.run(run()).status == "UNKNOWN"


def test_interrupted_attempt_stops_native_session(tmp_path):
    async def run():
        waiting = asyncio.Event()
        paths = []

        class PendingStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'id: 1\nevent: session\ndata: {"session_id":"s1"}\n\n'
                waiting.set()
                await asyncio.Future()

        def upstream(request):
            paths.append(request.url.path)
            if request.url.path.endswith("/stop"):
                assert request.content == b'{"session_id":"s1"}'
                return httpx.Response(200, json={"success": True, "data": {"stopped": True}})
            return httpx.Response(200, stream=PendingStream(), headers={"Content-Type": "text/event-stream"})

        async with httpx.AsyncClient(base_url="http://datus", transport=httpx.MockTransport(upstream)) as client:
            attempt = asyncio.create_task(DatusClient(client).run("operator", "Inspect", "explore", tmp_path / "trace.jsonl"))
            await asyncio.wait_for(waiting.wait(), timeout=2)
            attempt.cancel()
            with pytest.raises(asyncio.CancelledError):
                await attempt
        assert paths == ["/api/v1/chat/stream", "/api/v1/chat/stop"]

    asyncio.run(run())


def test_top_level_error_with_end_frame_fails(tmp_path):
    body = (
        'event: message\n'
        'data: {"session_id":"s1","payload":{"role":"assistant","depth":0,'
        '"content":[{"type":"error","payload":{"errorCode":"MODEL_NOT_FOUND"}}]}}\n\n'
        'event: end\ndata: {"session_id":"s1"}\n\n'
    )
    transport = httpx.MockTransport(lambda request: httpx.Response(
        200, text=body, headers={"Content-Type": "text/event-stream"},
    ))

    async def run():
        async with httpx.AsyncClient(base_url="http://datus", transport=transport) as client:
            return await DatusClient(client).run("lever-validation", "Inspect", "explore", tmp_path / "trace.jsonl")

    result = asyncio.run(run())
    assert (result.status, result.error_code) == ("FAILED", "MODEL_NOT_FOUND")


def test_manual_answer_resumes_same_session_and_keeps_waiting_trace(tmp_path):
    import json

    paths = []
    header = {"Content-Type": "text/event-stream"}
    waiting = tmp_path / "waiting.jsonl"
    resumed = tmp_path / "resumed.jsonl"
    prompt = {"interactionKey": "q1", "requests": [{"title": "Warehouse type"}]}

    def upstream(request):
        path = request.url.path
        paths.append(path)
        if path.endswith("/stream"):
            message = {"payload": {"content": [{"type": "user-interaction", "payload": prompt}]}}
            return httpx.Response(200, headers=header, text=(
                'id: 1\nevent: session\ndata: {"session_id":"s1"}\n\n'
                f'id: 2\nevent: message\ndata: {json.dumps(message)}\n\n'
            ))
        body = json.loads(request.content)
        if path.endswith("/user_interaction"):
            assert body == {"session_id": "s1", "interaction_key": "q1", "input": [["standard"]]}
            raise httpx.ReadTimeout("response lost", request=request)
        assert path.endswith("/resume") and body == {"session_id": "s1", "from_event_id": 2}
        return httpx.Response(200, headers=header, text='id: 3\nevent: end\ndata: {"session_id":"s1"}\n\n')

    async def run():
        async with httpx.AsyncClient(base_url="http://datus", transport=httpx.MockTransport(upstream)) as http:
            client = DatusClient(http)
            original = await client.run("operator", "Inspect", "explore", waiting)
            assert original.status == "WAITING_USER" and original.interaction == prompt
            continuation = {"session_id": original.session_id, "cursor": original.event_cursor,
                            "interaction_key": "q1", "answers": [["standard"]]}
            original_bytes = waiting.read_bytes()
            result = await client.run("operator", "", "explore", resumed, continuation=continuation,
                                      previous_trace=waiting)
            assert result.status == "COMPLETED"
            assert waiting.read_bytes() == original_bytes
            assert resumed.read_bytes().startswith(original_bytes)

    asyncio.run(run())
    assert [path.rsplit("/", 1)[-1] for path in paths] == ["stream", "user_interaction", "resume"]
