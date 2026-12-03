import json
import re
from time import sleep
from typing import Any, Literal
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .catalog import Catalog
from .common import DataAgentError
from .config import Settings
from .egress import EgressPolicy
from .latency import measure, timed
from .model_budget import reserve_tokens, settle_tokens
from .operational_logging import observed


class Action(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal[
        "get_context",
        "get_data_status",
        "run_pipeline",
        "query_data",
        "get_lineage",
        "investigate_change",
        "finish",
        "clarify",
    ]
    arguments: dict[str, Any] = Field(default_factory=dict)
    message: str = Field(default="", max_length=12000)
    missing_fields: list[
        Literal["metric", "start_date", "end_date", "state", "category", "group_by", "filters"]
    ] = Field(default_factory=list)


def parse_json(content):
    if not isinstance(content, str):
        raise DataAgentError("模型未返回有效的 JSON 字符串。")
    content = re.sub(r"<think>.*?</think>", "", content, flags=re.DOTALL).strip()
    content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content).strip()
    try:
        value = json.loads(content)
        if not isinstance(value, dict):
            raise ValueError("Expected JSON object")
        return value
    except (ValueError, TypeError):
        raise DataAgentError("模型未返回有效的 JSON 对象；将执行有限次数的格式重试。") from None


def parse_action(content):
    try:
        return Action.model_validate(parse_json(content))
    except ValidationError:
        raise DataAgentError("模型动作 JSON 不符合工具协议；将执行有限次数的格式重试。") from None


class ModelClient:
    """Bounded JSON transport shared by the Agent and direct-SQL baseline."""

    def __init__(self, settings: Settings, *, resources=None):
        self.settings = settings
        self.egress_resources = resources
        self.last_usage = {}
        self.response_model = settings.model
        self.last_attempts = 0

    def _validate(self):
        s = self.settings
        if s.provider not in ("deepseek", "ollama", "openai_compatible"):
            raise DataAgentError("模型提供商仅支持 deepseek、ollama 或 openai_compatible。")
        if s.provider == "deepseek":
            address = urlsplit(s.model_url)
            if address.scheme != "https" or address.hostname != "api.deepseek.com":
                raise DataAgentError(
                    "DeepSeek 适配器请使用 https://api.deepseek.com；代理服务请选择兼容适配器。"
                )
            if not s.api_key:
                raise DataAgentError("请在项目 .env 配置 DATA_AGENT_API_KEY 或 DEEPSEEK_API_KEY。")
            if s.model_thinking not in ("enabled", "disabled"):
                raise DataAgentError("DATA_AGENT_MODEL_THINKING 仅支持 enabled 或 disabled。")

    def health(self):
        s = self.settings
        try:
            self._validate()
            suffix = "/api/tags" if s.provider == "ollama" else "/models"
            headers = (
                {"Authorization": f"Bearer {s.api_key}"}
                if s.api_key and s.provider != "ollama"
                else {}
            )
            EgressPolicy(s).check(s.model_url + suffix, "model_health", {})
            with httpx.Client(timeout=8, trust_env=False, follow_redirects=False) as client:
                response = client.get(s.model_url + suffix, headers=headers)
                response.raise_for_status()
                body = response.json()
            names = (
                [m["name"] for m in body.get("models", [])]
                if s.provider == "ollama"
                else [m["id"] for m in body.get("data", [])]
            )
            return {
                "reachable": True,
                "models": names,
                "configured_model": s.model,
                "model_found": s.model in names,
                "provider": s.provider,
            }
        except (httpx.HTTPError, ValueError, KeyError, TypeError, DataAgentError) as exc:
            return {
                "reachable": False,
                "configured_model": s.model,
                "provider": s.provider,
                "error": type(exc).__name__,
                "message": str(exc)
                if isinstance(exc, DataAgentError)
                else "模型服务连接失败；请检查网络、密钥与配置。指标、SQL、流水线和血缘仍可使用。",
            }

    @timed("model.preflight")
    def _authorize(self, suffix, payload):
        catalog = Catalog(self.settings)
        with catalog.session():
            EgressPolicy(self.settings).check(
                self.settings.model_url + suffix, "model", payload,
                model=self.settings.model, resources=self.egress_resources,
            )
            return reserve_tokens(self.settings, payload)

    @observed("model")
    @timed("model.generate")
    def generate_json(self, messages, schema):
        s = self.settings
        self.last_usage = {}
        self.last_attempts = 0
        self._validate()
        headers = (
            {"Authorization": f"Bearer {s.api_key}"} if s.api_key and s.provider != "ollama" else {}
        )
        if s.provider == "ollama":
            suffix = "/api/chat"
            payload = {
                "model": s.model,
                "messages": messages,
                "stream": False,
                "format": schema,
                "keep_alive": "5m",
                "options": {
                    "temperature": 0.6,
                    "num_ctx": s.model_context,
                    "num_predict": s.model_max_tokens,
                },
            }
        else:
            suffix = "/chat/completions"
            payload = {
                "model": s.model,
                "messages": messages,
                "stream": False,
                "max_tokens": s.model_max_tokens,
                "response_format": {"type": "json_object"},
            }
            if s.provider == "deepseek":
                payload["thinking"] = {"type": s.model_thinking}
            if s.provider != "deepseek" or s.model_thinking == "disabled":
                payload["temperature"] = 0.6
        try:
            with httpx.Client(
                timeout=s.model_timeout, trust_env=False, follow_redirects=False
            ) as client:
                for attempt in range(min(s.max_retries, 2) + 1):
                    self.last_attempts += 1
                    ticket = self._authorize(suffix, payload)
                    with measure("model.http"):
                        response = client.post(s.model_url + suffix, headers=headers, json=payload)
                    if response.status_code in (400, 401, 402, 403, 404, 422, 429):
                        settle_tokens(s, ticket, 0)
                    if response.status_code not in (429, 500, 502, 503, 504) or attempt == min(
                        s.max_retries, 2
                    ):
                        break
                    try:
                        delay = min(
                            2.0,
                            max(
                                0.0, float(response.headers.get("Retry-After", 0.5 * (attempt + 1)))
                            ),
                        )
                    except ValueError:
                        delay = 0.5 * (attempt + 1)
                    sleep(delay)
                response.raise_for_status()
                body = response.json()
            self.response_model = body.get("model") or s.model
            if s.provider == "ollama":
                content = body["message"]["content"]
                self.last_usage = {
                    "input_tokens": body.get("prompt_eval_count", 0),
                    "output_tokens": body.get("eval_count", 0),
                }
                finish = "length" if body.get("done_reason") == "length" else "stop"
            else:
                content = body["choices"][0]["message"]["content"]
                u = body.get("usage", {})
                self.last_usage = {
                    "input_tokens": u.get("prompt_tokens", 0),
                    "output_tokens": u.get("completion_tokens", 0),
                    "cache_hit_tokens": u.get("prompt_cache_hit_tokens", 0),
                    "cache_miss_tokens": u.get("prompt_cache_miss_tokens", 0),
                }
                finish = body["choices"][0].get("finish_reason", "stop")
        except httpx.ConnectError:
            raise DataAgentError("模型服务无法连接，请检查 API 地址或推理服务。") from None
        except httpx.TimeoutException:
            raise DataAgentError("模型请求超时；可检查服务负载、上下文和生成长度限制。") from None
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            detail = {
                401: "密钥无效或缺失",
                402: "账户余额不足",
                429: "请求受限，有限重试后仍失败",
            }.get(status, "请检查模型名、协议或服务状态")
            raise DataAgentError(f"模型服务返回 HTTP {status}：{detail}。") from None
        except httpx.HTTPError:
            raise DataAgentError("模型服务连接中断，请检查推理服务状态。") from None
        except (KeyError, TypeError, ValueError, IndexError):
            raise DataAgentError("模型服务的响应格式不符合当前适配器协议。") from None
        total = sum(
            int(self.last_usage.get(name) or 0) for name in ("input_tokens", "output_tokens")
        )
        if total:
            settle_tokens(s, ticket, total)
        if finish == "length":
            raise DataAgentError("模型输出达到长度上限，JSON 未完成；请提高生成长度或缩小任务。")
        return parse_json(content), self.last_usage

    def generate(self, messages):
        value, usage = self.generate_json(messages, Action.model_json_schema())
        try:
            return Action.model_validate(value), usage
        except ValidationError:
            raise DataAgentError(
                "模型动作 JSON 不符合工具协议；将执行有限次数的格式重试。"
            ) from None
