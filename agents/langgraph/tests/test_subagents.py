"""test_subagents.py - least-privilege checks, using fake tools. No MCP, no LLM."""
from types import SimpleNamespace
from subagents.report import select_tools
from subagents.kafka_agent import KAFKA_TOOLS
from subagents.prometheus_agent import PROMETHEUS_TOOLS

# Fake tools: only .name matters to select_tools
ALL = [SimpleNamespace(name=n) for n in
       ["get_consumer_lag", "describe_consumer_group", "query_prometheus", "restart_consumer"]]


def test_kafka_gets_only_kafka_tools():
    names = {t.name for t in select_tools(ALL, KAFKA_TOOLS)}
    assert names == {"get_consumer_lag", "describe_consumer_group"}


def test_prometheus_gets_only_prometheus():
    names = {t.name for t in select_tools(ALL, PROMETHEUS_TOOLS)}
    assert names == {"query_prometheus"}


def test_action_tool_never_reaches_a_subagent():
    for allowed in (KAFKA_TOOLS, PROMETHEUS_TOOLS):
        names = {t.name for t in select_tools(ALL, allowed)}
        assert "restart_consumer" not in names
