"""Serve upstream Datus Web Chat with the workspace's free-model policy."""

import argparse
import os
from pathlib import Path

import uvicorn
import yaml
from fastapi.responses import JSONResponse

from datus.cli.web.chatbot import create_web_app
from datus.cli.web.config_manager import get_home_from_config
from datus.utils.path_manager import set_current_path_manager
from free_models import BASE_URL, PRIMARY_CHAT, earliest_free_chat, require_free_model


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--datasource", required=True)
    parser.add_argument("--config", required=True)
    args = parser.parse_args()
    args.chatbot_dist = "/chatbot-dist"
    args.log_level = "INFO"
    args.debug = False
    eligible_model = earliest_free_chat()
    chat_model = eligible_model or PRIMARY_CHAT
    allowed = {"type": "openai", "base_url": BASE_URL, "model": "${BAILIAN_CHAT_MODEL:-" + PRIMARY_CHAT + "}"}
    model = yaml.safe_load(Path(args.config).read_text(encoding="utf-8"))["agent"]["models"]
    if set(model) != {"bailian_free"} or any(model["bailian_free"].get(k) != v for k, v in allowed.items()):
        raise ValueError("Native Web Chat requires the approved Bailian provider")
    os.environ["BAILIAN_CHAT_MODEL"] = chat_model
    set_current_path_manager(get_home_from_config(args.config))
    app = create_web_app(args)

    @app.middleware("http")
    async def free_quota(request, call_next):
        path = request.url.path
        if request.method in {"PUT", "PATCH", "DELETE"} and path.startswith("/api/v1/config/"):
            return JSONResponse({"detail": "Provider settings come from the local project configuration"}, status_code=403)
        if request.method == "POST" and path == "/api/v1/config/models/test":
            return JSONResponse({"detail": "Model connectivity probes use the platform quota check"}, status_code=403)
        if request.method == "POST" and path == "/api/v1/chat/feedback":
            return JSONResponse({"detail": "Review reusable SQL and knowledge through the workbench"}, status_code=403)
        if request.method == "POST" and path.startswith("/api/v1/chat") and path != "/api/v1/chat/stop":
            try:
                if eligible_model is None:
                    raise ValueError("No configured free chat quota remains")
                require_free_model(chat_model, "chat")
                if path in {"/api/v1/chat", "/api/v1/chat/stream"}:
                    body = await request.json()
                    if body.get("model") not in (None, "", "custom/bailian_free"):
                        raise ValueError("Select the approved Bailian free model")
                    if body.get("datasource") not in (None, "", args.datasource):
                        raise ValueError("Select this workbench datasource")
                    root = body.get("workspace_root")
                    if root is not None and (
                        not isinstance(root, str) or Path(root).expanduser().resolve() != Path("/project")
                    ):
                        raise ValueError("Select the assigned project workspace")
                    if body.get("subagent_id") == "feedback":
                        raise ValueError("Review reusable SQL and knowledge through the workbench")
            except (ValueError, AttributeError) as error:
                return JSONResponse({"detail": str(error)}, status_code=403)
        return await call_next(request)

    uvicorn.run(app, host=args.host, port=8000)


if __name__ == "__main__":
    main()
