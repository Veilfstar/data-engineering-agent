"use client";

import { useEffect, useRef, useState } from "react";
import { configApi } from "../../../../lib/config-api/client";
import { useT } from "../../../../i18n/locale-context";
import type { InputContent } from "@ag-ui/core";
import type { RunForwardedProps } from "../../data-task-state";

type Prompt = Awaited<ReturnType<typeof configApi.listFollowups>>["prompts"][number];
export type SharedFollowupPayload = { attachments: InputContent[]; forwardedProps: RunForwardedProps };

export function SharedFollowups({ sessionId, draft, takeDraft, capture, execute, blocked }: {
  sessionId: string;
  draft: string;
  takeDraft: (text: string) => void;
  capture: () => { payload: SharedFollowupPayload; clear: () => void };
  execute: (text: string, payload: SharedFollowupPayload) => Promise<unknown>;
  blocked: boolean;
}) {
  const t = useT();
  const [open, setOpen] = useState(false);
  const [prompts, setPrompts] = useState<Prompt[]>([]);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const currentDraft = useRef<string | null>(draft);
  useEffect(() => {
    currentDraft.current = draft;
    return () => { currentDraft.current = null; };
  }, [draft]);

  useEffect(() => {
    if (!open) return;
    let disposed = false;
    const refresh = async () => {
      try {
        const result = await configApi.listFollowups(sessionId);
        if (!disposed) setPrompts(result.prompts);
      } catch {
        if (!disposed) setError(t("dataLink.followupsUnavailable"));
      }
    };
    void refresh();
    const timer = window.setInterval(() => void refresh(), 3000);
    return () => { disposed = true; window.clearInterval(timer); };
  }, [open, sessionId, t]);

  const change = async (operation: () => Promise<void>) => {
    if (busy) return;
    setBusy(true);
    setError("");
    try {
      await operation();
      setPrompts((await configApi.listFollowups(sessionId)).prompts);
    } catch {
      setError(t("dataLink.followupsFailed"));
    } finally {
      setBusy(false);
    }
  };

  return <details className="text-sm" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary>{t("dataLink.sharedFollowups")}</summary>
    {error && <p role="status">{error}</p>}
    <div className="flex flex-wrap gap-3 py-1">
      <button type="button" disabled={busy || !draft.trim()} onClick={() => void change(async () => {
        const { payload, clear } = capture();
        await configApi.changeFollowups(sessionId, { operation: "enqueue", id: crypto.randomUUID(), text: draft, payload });
        if (currentDraft.current === draft) {
          clear();
          takeDraft("");
        }
      })}>{t("dataLink.followupsAdd")}</button>
      <button type="button" disabled={busy || blocked || !!draft.trim() || !prompts.length || !!prompts[0]?.claimed}
        onClick={() => void change(async () => {
          const token = crypto.randomUUID();
          const { prompt } = await configApi.changeFollowups<{ prompt: (Prompt & { payload?: SharedFollowupPayload }) | null }>(sessionId, { operation: "claim", token });
          if (!prompt) return;
          if (currentDraft.current === null || currentDraft.current.trim()) {
            await configApi.changeFollowups(sessionId, { operation: "release", id: prompt.id, token });
            return;
          }
          try {
            if (prompt.payload) await execute(prompt.text, prompt.payload);
            else takeDraft(prompt.text);
          } catch (error) {
            await configApi.changeFollowups(sessionId, { operation: "release", id: prompt.id, token });
            throw error;
          }
          await configApi.changeFollowups(sessionId, { operation: "complete", id: prompt.id, token });
        })}>{t(prompts[0]?.rich ? "dataLink.followupsRun" : "dataLink.followupsTake")}</button>
    </div>
    <ul className="max-h-28 overflow-y-auto">
      {prompts.map(prompt => <li key={prompt.id} className="flex items-start justify-between gap-2 py-1">
        <span className="break-words">{prompt.text}</span>
        <button type="button" disabled={busy || !!prompt.claimed} onClick={() => void change(async () => {
          await configApi.changeFollowups(sessionId, { operation: "delete", id: prompt.id });
        })}>{t("dataLink.followupsDelete")}</button>
      </li>)}
    </ul>
  </details>;
}
