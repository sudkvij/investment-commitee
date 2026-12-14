"""LLM access: one chat model per committee/debate role, built from settings.

Calls go through LangChain chat models (Anthropic + OpenAI), exactly like the
original scripts. Nothing sets `temperature`: newer Claude models reject it.
"""
from __future__ import annotations

import asyncio
from typing import Any, Literal

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, SystemMessage
from langchain_core.outputs import ChatGeneration, ChatResult

from ic.config import Settings, get_settings

Role = Literal["reasoning", "specialist", "sentiment", "bull", "bear", "devil", "judge"]

# max_tokens per role, as in the original scripts.
_MAX_TOKENS: dict[Role, int] = {
    "reasoning": 2000,
    "specialist": 1500,
    "sentiment": 800,
    "bull": 1500,
    "bear": 1500,
    "devil": 1000,
    "judge": 1500,
}

_models: dict[Role, BaseChatModel] = {}
_semaphores: dict[int, asyncio.Semaphore] = {}


class LLMConfigError(RuntimeError):
    """A role's model cannot be built (e.g. missing API key)."""


def model_id_for(role: Role, settings: Settings | None = None) -> str:
    s = settings or get_settings()
    return str(getattr(s, f"model_{role}"))


def provider_for(model_id: str) -> Literal["anthropic", "openai"]:
    m = model_id.lower()
    if m.startswith("claude"):
        return "anthropic"
    if m.startswith(("gpt", "o1", "o3", "o4", "chatgpt")):
        return "openai"
    raise LLMConfigError(f"Cannot infer provider for model {model_id!r}")


def missing_credentials(roles: list[Role], settings: Settings | None = None) -> list[str]:
    """Names of env vars that must be set before these roles can run."""
    s = settings or get_settings()
    if s.use_fake_llm:
        return []
    missing: set[str] = set()
    for role in roles:
        provider = provider_for(model_id_for(role, s))
        if provider == "anthropic" and s.anthropic_api_key is None:
            missing.add("ANTHROPIC_API_KEY")
        if provider == "openai" and s.openai_api_key is None:
            missing.add("OPENAI_API_KEY")
    return sorted(missing)


def _build(role: Role, s: Settings) -> BaseChatModel:
    if s.use_fake_llm:
        return FakeRoleModel(role=role)
    model_id = model_id_for(role, s)
    max_tokens = _MAX_TOKENS[role]
    if provider_for(model_id) == "anthropic":
        from langchain_anthropic import ChatAnthropic

        kwargs: dict[str, Any] = {}
        if s.anthropic_api_key is not None:
            kwargs["api_key"] = s.anthropic_api_key
        return ChatAnthropic(  # type: ignore[call-arg]
            model=model_id,
            max_tokens=max_tokens,
            max_retries=s.llm_max_retries,
            default_request_timeout=s.llm_timeout_s,
            **kwargs,
        )
    from langchain_openai import ChatOpenAI

    kwargs = {}
    if s.openai_api_key is not None:
        kwargs["api_key"] = s.openai_api_key
    return ChatOpenAI(  # type: ignore[call-arg]
        model=model_id,
        max_tokens=max_tokens,
        max_retries=s.llm_max_retries,
        timeout=s.llm_timeout_s,
        **kwargs,
    )


def get_model(role: Role) -> BaseChatModel:
    if role not in _models:
        _models[role] = _build(role, get_settings())
    return _models[role]


def reset_models() -> None:
    _models.clear()
    _semaphores.clear()


def _semaphore() -> asyncio.Semaphore:
    loop_id = id(asyncio.get_running_loop())
    if loop_id not in _semaphores:
        _semaphores[loop_id] = asyncio.Semaphore(get_settings().llm_max_concurrency)
    return _semaphores[loop_id]


def message_text(content: Any) -> str:
    """Flatten an AIMessage.content (str or list of content blocks) to text."""
    if isinstance(content, str):
        return content
    parts: list[str] = []
    for block in content or []:
        if isinstance(block, str):
            parts.append(block)
        elif isinstance(block, dict) and block.get("type") == "text":
            parts.append(str(block.get("text", "")))
    return "".join(parts)


async def ask(role: Role, system: str, human: str) -> str:
    """One system+human round trip on the model assigned to `role`."""
    model = get_model(role)
    async with _semaphore():
        out = await model.ainvoke([SystemMessage(content=system), HumanMessage(content=human)])
    return message_text(out.content)


# ---------------------------------------------------------------------------
# Fake model — deterministic canned answers in the formats the parsers expect.
# Used when USE_FAKE_LLM=true (tests, demos, CI): no keys, no spend.
# ---------------------------------------------------------------------------
class FakeRoleModel(BaseChatModel):
    role: str

    @property
    def _llm_type(self) -> str:
        return "fake-role-model"

    def _reply(self, system: str) -> str:
        if self.role == "reasoning" and "Portfolio Manager" in system:
            return (
                "[fake] Analysts are constructive on balance; macro is neutral.\n"
                "ACTION=BUY; CONFIDENCE=65; SIZE_PCT=1.5"
            )
        if self.role == "reasoning":
            return "VERDICT=APPROVED; REASON=[fake] sizing and confidence within limits."
        if self.role == "bull":
            return "[fake] Strong catalysts and valuation support.\nBULL_CONVICTION=70"
        if self.role == "bear":
            return "[fake] Valuation stretched; macro headwinds.\nBEAR_CONVICTION=55"
        if self.role == "devil":
            return "[fake] Bull over-relies on one catalyst; bear ignores cash flow."
        if self.role == "judge":
            return "VERDICT=BUY\nCONFIDENCE=60\nRATIONALE=[fake] Bull case better evidenced."
        if self.role == "sentiment":
            return "[fake] Coverage is mixed across publishers. Sentiment: MIXED."
        return "[fake] Balanced picture. Tilt: NEUTRAL."

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: Any = None,
        **kwargs: Any,
    ) -> ChatResult:
        system = next((message_text(m.content) for m in messages if m.type == "system"), "")
        msg = AIMessage(
            content=self._reply(system),
            response_metadata={"model_name": f"fake-{self.role}"},
            usage_metadata={"input_tokens": 100, "output_tokens": 50, "total_tokens": 150},
        )
        return ChatResult(generations=[ChatGeneration(message=msg)])
