import json
from dataclasses import replace

import httpx
import pytest

from data_agent.agent import AgentRunner
from data_agent.common import DataAgentError
from data_agent.egress import model_scope
from data_agent.model import Action, ModelClient, parse_action
from data_agent.tools import Tools


@pytest.fixture(autouse=True)
def public_protocol_scope():
    with model_scope(["demo"]):
        yield


class ScriptedClient:
    """A transport test double; these tests do not claim real model accuracy."""

    def __init__(self, actions):
        self.actions = iter(actions)

    def generate(self, messages):
        value = next(self.actions)
        if isinstance(value, Exception):
            raise value
        return Action.model_validate(value), {"input_tokens": 10, "output_tokens": 5}


def test_langgraph_executes_grounded_sequence(read_sample):
    settings, _, _ = read_sample
    client = ScriptedClient(
        [
            {"action": "get_data_status"},
            {"action": "query_data", "arguments": {"metric": {"metric": "order_count"}}},
            {"action": "get_lineage"},
            {"action": "finish", "message": "查询执行完成，结果见查询记录。"},
        ]
    )
    result = AgentRunner(settings, "demo", client=client).run("已送达订单数是多少？")
    assert result["status"] == "completed"
    assert result["tool_calls"] == 3
    assert len(result["query_ids"]) == 1
    assert result["usage"]["input_tokens"] == 40
    assert result["trace"][3]["output"]["rows"] == [{"order_count": 3}]


def test_clarification_does_not_invent_data(read_sample):
    settings, _, _ = read_sample
    result = AgentRunner(
        settings,
        "demo",
        client=ScriptedClient(
            [{"action": "clarify", "message": "历史数据不覆盖今天，请指定历史日期。"}]
        ),
    ).run("今天卖了多少？")
    assert result["status"] == "clarification" and not result["query_ids"]


def test_tool_budget_is_bounded(read_sample):
    settings, _, _ = read_sample
    client = ScriptedClient([{"action": "get_data_status"}] * 10)
    result = AgentRunner(replace(settings, max_calls=2), "demo", client=client).run("检查数据")
    assert result["status"] == "budget_exhausted" and result["tool_calls"] == 2


def test_tool_errors_are_bounded(read_sample):
    settings, _, _ = read_sample
    client = ScriptedClient(
        [{"action": "query_data", "arguments": {"sql": "DROP TABLE orders"}}] * 10
    )
    result = AgentRunner(settings, "demo", client=client).run("查询")
    assert result["status"] == "tool_error"
    assert result["tool_calls"] == settings.max_retries + 1


def test_model_unavailable_is_explicit(read_sample):
    settings, _, _ = read_sample
    client = ScriptedClient([DataAgentError("模型服务无法连接。")])
    result = AgentRunner(settings, "demo", client=client).run("查订单")
    assert result["status"] == "model_error" and result["tool_calls"] == 0
    assert "无法连接" in result["answer"]


def test_failed_query_cannot_be_reported_as_completed(read_sample):
    settings, _, _ = read_sample
    client = ScriptedClient(
        [
            {"action": "query_data", "arguments": {"sql": "SELECT missing FROM orders"}},
            {"action": "finish", "message": "订单数为 999999。"},
        ]
    )
    result = AgentRunner(settings, "demo", client=client).run("查订单数")
    assert result["status"] == "query_failed"
    assert "999999" not in result["answer"]
    assert "未成功" in result["answer"]


def test_format_retry_is_bounded(read_sample):
    settings, _, _ = read_sample
    client = ScriptedClient([DataAgentError("模型未返回有效 JSON")] * 10)
    result = AgentRunner(settings, "demo", client=client).run("查订单")
    assert result["status"] == "model_error"
    assert len(result["trace"]) == settings.max_retries + 1


def test_pipeline_requires_host_authorization(read_sample):
    settings, _, _ = read_sample
    with pytest.raises(DataAgentError, match="未授权"):
        Tools(settings, "demo").call("run_pipeline", {})
    with pytest.raises(Exception):
        Tools(settings, "demo").call("query_data", {"sql": "SELECT 1", "execute_code": "danger"})


def test_model_json_validation():
    assert parse_action('```json\n{"action":"get_context"}\n```').action == "get_context"
    assert (
        parse_action('<think>private text</think>{"action":"finish","message":"完成"}').message
        == "完成"
    )
    with pytest.raises(DataAgentError):
        parse_action("I think the answer is 3")
    with pytest.raises(DataAgentError):
        parse_action('{"action":"execute_python"}')


@pytest.mark.parametrize("provider", ["ollama", "openai_compatible", "deepseek"])
def test_model_http_protocol_without_network(read_sample, monkeypatch, provider):
    settings, _, _ = read_sample
    observed = []

    def handler(request):
        payload = json.loads(request.content)
        assert ("authorization" in request.headers) == (provider != "ollama")
        observed.append((request.url.path, payload))
        content = '{"action":"get_data_status","arguments":{},"message":""}'
        return httpx.Response(
            200,
            json={
                "message": {"content": content},
                "prompt_eval_count": 12,
                "eval_count": 3,
                "choices": [{"message": {"content": content}}],
                "usage": {"prompt_tokens": 12, "completion_tokens": 3},
            },
        )

    actual_client = httpx.Client
    monkeypatch.setattr(
        "data_agent.model.httpx.Client",
        lambda **kwargs: actual_client(transport=httpx.MockTransport(handler)),
    )
    action, usage = ModelClient(
        replace(
            settings,
            provider=provider,
            api_key="test-secret",
            model_url="https://api.deepseek.com"
            if provider == "deepseek"
            else "https://test/v1"
            if provider == "openai_compatible"
            else "https://test",
        )
    ).generate([{"role": "user", "content": "查询"}])
    assert action.action == "get_data_status" and usage["input_tokens"] == 12
    assert observed[0][1]["model"] == "deepseek-flash"
    assert observed[0][0].endswith("api/chat" if provider == "ollama" else "chat/completions")
