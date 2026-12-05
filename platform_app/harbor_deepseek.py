"""Configure the pinned Datus CLI for DeepSeek benchmark tool calls."""

from dataclasses import replace


def disable_deepseek_thinking(model_class):
    build_agent = model_class._build_agent

    def build(self, *args, **kwargs):
        agent = build_agent(self, *args, **kwargs)
        if self.model_name == "deepseek-flash":
            settings = agent.model_settings
            agent.model_settings = replace(
                settings,
                reasoning=None,
                extra_body={**(settings.extra_body or {}), "thinking": {"type": "disabled"}},
            )
        return agent

    model_class._build_agent = build


if __name__ == "__main__":
    import sys

    from datus.entrypoints import cli_main
    from datus.models.openai_compatible import OpenAICompatibleModel

    disable_deepseek_thinking(OpenAICompatibleModel)
    sys.argv.pop(0)
    raise SystemExit(cli_main())
