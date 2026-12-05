"""Package checked architecture and analysis artifacts for the original DAComp judges."""

import argparse
import json
import re
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

import yaml

from platform_app.export_dacomp import checked_artifact
from platform_app.runtime.acceptance import require_integration_acceptance
from platform_app.runtime.import_dacomp_tasks import TASK_ROOT

TASK_ID = re.compile(r"dacomp-(?:de-arch-)?(?:zh-)?\d{3}(?:-zh)?")
IMAGE_PATH = re.compile(r"(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+\.(?:png|jpeg|jpg|webp)")


def write_blueprint(task, source, target):
    body = yaml.safe_load(source.read_text(encoding="utf-8-sig"))
    if not isinstance(body, dict) or not body:
        raise ValueError("Architecture artifact must be a YAML mapping")
    target.mkdir(parents=True, exist_ok=True)
    file = target / f"{task}.yaml"
    with file.open("x", encoding="utf-8") as output:
        yaml.safe_dump(body, output, allow_unicode=True, sort_keys=False)
    return file


def write_analysis(task, answer, trace, images, target):
    target = target.resolve()
    report_text = answer.read_text(encoding="utf-8-sig").strip()
    trajectory = trace.read_text(encoding="utf-8-sig").strip()
    if not report_text or not trajectory:
        raise ValueError("Analysis answer and trajectory must contain evidence")
    if target.exists():
        raise FileExistsError(target)
    for name in images:
        if not IMAGE_PATH.fullmatch(name) or f"]({name})" not in report_text:
            raise ValueError(f"The approved image is not referenced by the answer: {name}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".analysis-export-", dir=target.parent) as scratch:
        staging = Path(scratch) / "prediction"
        staging.mkdir()
        answer_name, trace_name = f"{task}.md", f"{task}-traj.txt"
        (staging / answer_name).write_text(report_text, encoding="utf-8")
        (staging / trace_name).write_text(trajectory, encoding="utf-8")
        for name, source in images.items():
            destination = staging / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, destination)
        output = {
            "instance_id": task, "answer": report_text, "trajectory": trajectory,
            "answer_path": str(target / answer_name), "trajectory_path": str(target / trace_name),
            "answer_images": [str(target / name) for name in images],
        }
        (staging / "prediction.jsonl").write_text(json.dumps(output, ensure_ascii=False) + "\n", encoding="utf-8")
        staging.rename(target)
    return target / "prediction.jsonl"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("arch", "da"))
    parser.add_argument("--acceptance", required=True, type=Path)
    parser.add_argument("--task", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--blueprint", type=UUID)
    parser.add_argument("--answer", type=UUID)
    parser.add_argument("--trace", type=UUID)
    parser.add_argument("--image", action="append", default=[], metavar="ANSWER_PATH=ARTIFACT_ID")
    args = parser.parse_args()
    require_integration_acceptance(args.acceptance)
    if not TASK_ID.fullmatch(args.task) or (args.suite == "arch") != args.task.startswith("dacomp-de-arch-"):
        parser.error("Unexpected official task ID for this suite")
    target = args.output.resolve()
    if target.is_relative_to(TASK_ROOT.parent.parent.resolve()):
        parser.error("Place predictions outside the registered DAComp input and scoring directories")
    if args.suite == "arch":
        if not args.blueprint or args.answer or args.trace or args.image:
            parser.error("Architecture export requires one checked blueprint")
        origin = TASK_ROOT / args.task.removesuffix("-zh").replace("de-arch-zh-", "de-arch-")
        if not (origin / "question.md").is_file():
            parser.error("Unknown architecture task in the registered English task release")
        blueprint, _ = checked_artifact(args.blueprint, "local-operator", (".yaml", ".yml", ".json"))
        print(write_blueprint(args.task, blueprint, target))
    else:
        if args.blueprint or not args.answer or not args.trace:
            parser.error("Analysis export requires checked answer and trajectory artifacts")
        answer, _ = checked_artifact(args.answer, "local-operator", ".md")
        trace, _ = checked_artifact(args.trace, "local-operator", (".txt", ".jsonl"))
        images = {}
        for mapping in args.image:
            name, separator, artifact_id = mapping.partition("=")
            if not separator or not IMAGE_PATH.fullmatch(name) or name in images:
                parser.error("Invalid or duplicate analysis image mapping")
            images[name], _ = checked_artifact(UUID(artifact_id), "local-operator", Path(name).suffix)
        print(write_analysis(args.task, answer, trace, images, target))


if __name__ == "__main__":
    main()
