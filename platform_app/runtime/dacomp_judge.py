"""Run the pinned DAComp rubrics with a Bailian-only judge transport."""

import argparse
import csv
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

from platform_app.free_models import BASE_URL, VISION_JUDGE_MODEL, require_free_model
from platform_app.runtime.acceptance import require_integration_acceptance


def architecture(args, complete):
    from evaluate import DEDEvaluator

    class BailianJudge(DEDEvaluator):
        def call_llm_api(self, prompt, model_name, max_retries=5):
            return complete(model_name, [{"role": "user", "content": prompt}]).content

    judge = BailianJudge(
        eval_model=args.model, project_path=str(args.predictions), results_dir=str(args.output),
        gold_en_jsonl=str(args.gold / "dacomp-arch-gold.jsonl"),
        gold_zh_jsonl=str(args.gold / "dacomp-arch-zh-gold.jsonl"), max_workers=1,
    )
    result = judge.evaluate_single_task(str(args.predictions), args.task)
    judge.save_task_result(result)
    (args.output / "native_report.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return int("error" in result or "parse_error" in result.get("evaluation", {}))


def analysis(args, complete):
    from core import config, tasks
    from llm_judge import main as run_native

    with args.predictions.open(encoding="utf-8-sig") as stream:
        ids = [json.loads(line)["instance_id"] for line in stream if line.strip()]
    if ids != [args.task]:
        raise ValueError("DAComp DA requires one official prediction JSONL record for the selected task")
    config.model_config.clear()
    for model in (args.model, VISION_JUDGE_MODEL):
        config.model_config[model] = {"model_name": model}
    config.VISION_CAPABLE_MODEL_CONFIGS.add(VISION_JUDGE_MODEL)
    tasks.llm_completion = lambda messages, model_config_name: complete(model_config_name, messages)
    native_output = args.output / "native"
    sys.argv = [
        "llm_judge.py", "--inputs", str(args.predictions), "--metadata-root", str(args.gold),
        "--output-dir", str(native_output), "--rubrics-model", args.model, "--gsb-model-text", args.model,
        "--gsb-model-vis", VISION_JUDGE_MODEL, "--max-workers", "1", "--language", args.language,
    ]
    run_native()
    reports = []
    for path in sorted(native_output.rglob("*.csv")):
        with path.open(encoding="utf-8-sig", newline="") as stream:
            if any(row.get("instance_id") == args.task for row in csv.DictReader(stream)):
                reports.append(path.relative_to(args.output).as_posix())
    (args.output / "native_report.json").write_text(json.dumps({"task": args.task, "reports": reports}), encoding="utf-8")
    return int(not reports)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("arch", "da"))
    parser.add_argument("--acceptance", type=Path, required=True)
    parser.add_argument("--task", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--predictions", type=Path, required=True)
    parser.add_argument("--gold", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--language", choices=("en", "zh"), default="en")
    parser.add_argument("--max-calls", type=int, choices=range(1, 65), default=32)
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    if not args.task.startswith("dacomp-") or not args.task.replace("-", "").isalnum():
        parser.error("Invalid DAComp instance ID")
    from openai import OpenAI

    root = Path(__file__).resolve().parents[2] / "vendor/DAComp"
    sys.path.insert(0, str(root / ("dacomp-de/evaluation_suite_arch" if args.suite == "arch" else "dacomp-da/evaluation_suite")))
    models = {require_free_model(args.model, "chat"): "chat"}
    if args.suite == "da":
        models[require_free_model(VISION_JUDGE_MODEL, "vision")] = "vision"
    key = os.environ.get("BAILIAN_PROJECT_KEY")
    if not key:
        parser.error("BAILIAN_PROJECT_KEY is required")
    calls = 0
    provider_stopped = False
    with OpenAI(base_url=BASE_URL, api_key=key, timeout=60, max_retries=0) as client:
        def complete(model, messages):
            nonlocal calls, provider_stopped
            if provider_stopped or calls >= args.max_calls:
                provider_stopped = True
                raise RuntimeError("The judge is stopped or its request budget was reached")
            kind = models.get(model)
            require_free_model(model, kind)
            calls += 1
            try:
                if kind == "vision":
                    with client.chat.completions.create(
                        model=model, messages=messages, modalities=["text"], stream=True,
                        temperature=0, max_tokens=4096, extra_body={"enable_thinking": False},
                    ) as stream:
                        content = "".join(chunk.choices[0].delta.content or "" for chunk in stream if chunk.choices)
                    return SimpleNamespace(role="assistant", content=content)
                result = client.chat.completions.create(
                    model=model, messages=messages, max_tokens=4096, temperature=0,
                    extra_body={"enable_thinking": False},
                )
                return result.choices[0].message
            except Exception:
                provider_stopped = True
                raise RuntimeError("The approved Bailian judge request failed") from None

        status = architecture(args, complete) if args.suite == "arch" else analysis(args, complete)
    return int(bool(status or provider_stopped))


if __name__ == "__main__":
    raise SystemExit(main())
