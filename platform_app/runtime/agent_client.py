"""Datus 0.4.3 REST/SSE transport with cursor-based reconnect."""

import asyncio
import csv
import io
import json
import re
from dataclasses import dataclass
from time import monotonic
from typing import AsyncIterable, AsyncIterator
from uuid import uuid4

import httpx
from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError


@dataclass(frozen=True)
class Event:
    kind: str
    cursor: int | None
    payload: dict


async def events(lines: AsyncIterable[str]) -> AsyncIterator[Event]:
    kind = "message"
    cursor = None
    data = []
    async for line in lines:
        if not line:
            if data:
                payload = json.loads("\n".join(data))
                if not isinstance(payload, dict):
                    raise ValueError("Datus SSE data must be a JSON object")
                yield Event(kind, cursor, payload)
            kind, cursor, data = "message", None, []
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "id":
            cursor = int(value) if value.isdecimal() else None
        elif field == "event":
            kind = value
        elif field == "data":
            data.append(value)


@dataclass(frozen=True)
class ToolResult:
    status: str
    data_ref: str
    error_code: str | None
    retryable: bool
    elapsed_ms: int
    trace_id: str
    session_id: str | None
    event_cursor: int | None
    interaction: dict | None = None


class EvaluationContainerError(RuntimeError):
    """The isolated inference container could not start or expose its port."""


def prediction_failure_category(traces, error):
    """Classify native benchmark failures without keeping provider error text in reports."""
    observed = set()
    for trace in traces:
        if not trace.is_file():
            continue
        with trace.open(encoding="utf-8") as stream:
            for line in stream:
                payload = json.loads(line).get("payload") or {}
                parts = (payload.get("payload") or {}).get("content") or []
                for part in parts:
                    if part.get("type") == "user-interaction":
                        observed.add("PREDICTION_INTERACTION_REQUIRED")
                    if part.get("type") != "error":
                        continue
                    message = str((part.get("payload") or {}).get("content", "")).casefold()
                    if "free quota exhausted" in message:
                        observed.add("FREE_QUOTA_EXHAUSTED")
                    if "max turns" in message and "exceeded" in message:
                        observed.add("PREDICTION_STEP_BUDGET")
                    if "truncated" in message and "output token limit" in message:
                        observed.add("PREDICTION_OUTPUT_TOKEN_BUDGET")
                message = str(payload.get("error") or payload.get("message") or "").casefold()
                if "max turns" in message and "exceeded" in message:
                    observed.add("PREDICTION_STEP_BUDGET")
    for category in ("FREE_QUOTA_EXHAUSTED", "PREDICTION_STEP_BUDGET",
                     "PREDICTION_OUTPUT_TOKEN_BUDGET", "PREDICTION_INTERACTION_REQUIRED"):
        if category in observed:
            return category
    if isinstance(error, EvaluationContainerError):
        return "EVALUATION_CONTAINER_UNAVAILABLE"
    if isinstance(error, httpx.HTTPStatusError):
        return f"DATUS_HTTP_{error.response.status_code}"
    if isinstance(error, httpx.TransportError):
        return "DATUS_TRANSPORT_ERROR"
    return "PREDICTION_TIMEOUT" if isinstance(error, TimeoutError) else "PREDICTION_FAILED"


def assistant_sql(trace):
    statement = None
    markdown = []
    with trace.open(encoding="utf-8") as stream:
        for line in stream:
            payload = json.loads(line)["payload"].get("payload", {})
            if payload.get("role") != "assistant" or payload.get("depth", 0) != 0:
                continue
            content_items = payload.get("content", [])
            fragments = [item["payload"]["content"] for item in content_items
                         if item.get("type") == "markdown" and isinstance(item.get("payload", {}).get("content"), str)
                         and not item["payload"].get("kind")]
            if fragments:
                markdown = fragments
            for item in content_items:
                content = item.get("payload", {})
                if item.get("type") == "code" and content.get("codeType") == "sql":
                    statement = content.get("content")
    if statement is not None:
        return statement
    matches = re.findall(r"^\s*```sql[^\S\n]*\r?\n([\s\S]+?)^\s*```[^\S\n]*$", "\n".join(markdown),
                         flags=re.MULTILINE | re.IGNORECASE)
    return matches[0].strip() if len(matches) == 1 else None


def assistant_markdown(trace):
    """Read the final top-level Markdown message, leaving tool output in the trace."""
    messages = {}
    with trace.open(encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            payload = event["payload"].get("payload", {})
            if payload.get("role") != "assistant" or payload.get("depth", 0) != 0:
                continue
            parts = [item["payload"]["content"] for item in payload.get("content", [])
                     if item.get("type") == "markdown" and item.get("payload", {}).get("content")
                     and not item["payload"].get("kind")]
            if parts:
                key = payload.get("message_id") or payload.get("messageId") or payload.get("id") or event.get("cursor")
                previous = messages.get(key, "") if event["payload"].get("type") == "appendMessage" else ""
                messages[key] = previous + "\n".join(parts)
    return next(reversed(messages.values()), "")


def trace_usage(trace):
    tokens = None
    tools = 0
    with trace.open(encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            payload = event["payload"]
            if event.get("kind") == "end" and type(payload.get("total_tokens")) is int:
                tokens = payload["total_tokens"]
            tools += sum(part.get("type") == "call-tool" for part in payload.get("payload", {}).get("content", []))
    return tokens, tools


def observed_count(trace, expected_table):
    requests = set()
    for line in trace.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        for item in event["payload"].get("payload", {}).get("content", []):
            payload = item["payload"]
            if item["type"] == "call-tool" and payload.get("toolName") == "execute_sql":
                sql = payload.get("toolParams", {}).get("sql", "")
                try:
                    query = parse_one(sql, read="duckdb")
                except SqlglotError:
                    continue
                tables = {f"{table.db}.{table.name}".casefold() for table in query.find_all(exp.Table)}
                if tables == {expected_table.casefold()} and query.find(exp.Count) is not None:
                    requests.add(payload["callToolId"])
            if item["type"] == "call-tool-result" and payload.get("callToolId") in requests:
                tool = payload.get("result") or {}
                data = tool.get("result") or {}
                if not tool.get("success") or not isinstance(data, dict):
                    continue
                rows = list(csv.DictReader(io.StringIO(data.get("compressed_data") or "")))
                columns = data.get("original_columns") or []
                if len(rows) == len(columns) == 1 and rows[0].get(columns[0], "").isdigit():
                    return int(rows[0][columns[0]])
    return None


class DatusClient:
    def __init__(self, client: httpx.AsyncClient):
        self.client = client

    async def stop(self, user_id, session_id):
        try:
            async with asyncio.timeout(5):
                response = await self.client.post(
                    "/api/v1/chat/stop", headers={"X-Datus-User-Id": user_id},
                    json={"session_id": session_id}, timeout=5,
                )
            response.raise_for_status()
            payload = response.json()
            return payload.get("success") is True and (payload.get("data") or {}).get("stopped") is True
        except (httpx.HTTPError, TimeoutError, ValueError, AttributeError):
            return False

    async def run(self, user_id, message, subagent, trace, *, datasource=None, table_paths=None,
                  metric_paths=None, sql_paths=None, knowledge_paths=None,
                  interactive=None,
                  continuation=None, previous_trace=None, checkpoint=None, max_turns=12):
        started = monotonic()
        trace_id = uuid4().hex
        headers = {"X-Datus-User-Id": user_id}
        endpoint = "/api/v1/chat/stream"
        request = {
            "message": message, "subagent_id": subagent, "max_turns": max_turns,
            "prompt_language": "zh",
        }
        if datasource is not None:
            request["datasource"] = datasource
        if interactive is not None:
            request["interactive"] = interactive
        for key, paths in (("table_paths", table_paths), ("metric_paths", metric_paths),
                           ("sql_paths", sql_paths), ("knowledge_paths", knowledge_paths)):
            if paths:
                request[key] = list(paths)
        cursor = session_id = None
        timed_out = False
        if continuation is not None:
            session_id, cursor = continuation["session_id"], continuation["cursor"]
            endpoint = "/api/v1/chat/resume"
            request = {"session_id": session_id, "from_event_id": cursor}

        def result(status, code=None, retryable=False, interaction=None):
            return ToolResult(
                status, str(trace), code, retryable, int((monotonic() - started) * 1000),
                trace_id, session_id, cursor, interaction,
            )

        trace.parent.mkdir(parents=True, exist_ok=True)
        with trace.open("x", encoding="utf-8") as output:
            if previous_trace is not None:
                with previous_trace.open(encoding="utf-8") as original:
                    for line in original:
                        output.write(line)
            if continuation is not None:
                if checkpoint is not None and not await checkpoint(session_id):
                    return result("UNKNOWN", "ATTEMPT_LEASE_ENDED")
                try:
                    submitted = await self.client.post(
                        "/api/v1/chat/user_interaction", headers=headers,
                        json={"session_id": session_id, "interaction_key": continuation["interaction_key"],
                              "input": continuation["answers"]},
                    )
                    if submitted.status_code < 500:
                        submitted.raise_for_status()
                        payload = submitted.json()
                        if not payload.get("success") and payload.get("errorCode") not in {
                            "INTERACTION_NOT_FOUND", "SESSION_NOT_FOUND",
                        }:
                            return result("UNKNOWN", "DATUS_INTERACTION_REJECTED")
                except httpx.HTTPStatusError:
                    return result("UNKNOWN", "DATUS_INTERACTION_REJECTED")
                except httpx.TimeoutException:
                    timed_out = True
                except (httpx.TransportError, ValueError):
                    pass
                except asyncio.CancelledError:
                    await self.stop(user_id, session_id)
                    raise
            for attempt in range(2):
                try:
                    async with self.client.stream("POST", endpoint, headers=headers, json=request) as response:
                        response.raise_for_status()
                        if not response.headers.get("content-type", "").startswith("text/event-stream"):
                            return result("UNKNOWN", "SESSION_UNAVAILABLE")
                        async for event in events(response.aiter_lines()):
                            if event.cursor is not None and cursor is not None and event.cursor <= cursor:
                                continue
                            output.write(json.dumps(event.__dict__, ensure_ascii=False) + "\n")
                            output.flush()
                            if event.cursor is not None:
                                cursor = event.cursor
                            observed = event.payload.get("session_id")
                            if observed and observed != session_id:
                                session_id = observed
                                if checkpoint is not None and not await checkpoint(session_id):
                                    return result("UNKNOWN", "ATTEMPT_LEASE_ENDED")
                            if event.kind == "error":
                                return result("FAILED", event.payload.get("error_type", "DATUS_ERROR"))
                            if event.kind == "end":
                                return result("COMPLETED")
                            message = event.payload.get("payload", {})
                            contents = message.get("content", [])
                            if message.get("role") == "assistant" and message.get("depth", 0) == 0:
                                failure = next((item for item in contents if item.get("type") == "error"), None)
                                if failure is not None:
                                    return result("FAILED", failure.get("payload", {}).get("errorCode") or "DATUS_ERROR")
                            for item in contents:
                                prompt = item.get("payload", {})
                                if item.get("type") != "user-interaction" or not prompt.get("requests"):
                                    continue
                                if not session_id or cursor is None or not prompt.get("interactionKey"):
                                    return result("UNKNOWN", "DATUS_INTERACTION_UNIDENTIFIED")
                                return result("WAITING_USER", "DATUS_INTERACTION", interaction=prompt)
                except httpx.HTTPStatusError as exc:
                    code = exc.response.status_code
                    if code < 500 and attempt == 0 and continuation is None:
                        return result("FAILED", f"HTTP_{code}", code == 429)
                except httpx.TimeoutException:
                    timed_out = True
                except (httpx.TransportError, ValueError):
                    pass
                except asyncio.CancelledError:
                    if session_id is not None:
                        await self.stop(user_id, session_id)
                    raise
                if session_id is None:
                    break
                endpoint = "/api/v1/chat/resume"
                request = {"session_id": session_id, "from_event_id": cursor}
        if timed_out and session_id is not None:
            await self.stop(user_id, session_id)
        return result("UNKNOWN", "UNCONFIRMED_TERMINAL_STATE")
