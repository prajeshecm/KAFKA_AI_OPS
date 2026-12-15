#describe_consumer_group"""prometheus_agent.py - B8: Prometheus subagent, PromQL only."""
import asyncio
from langchain.agents import create_agent
from subagents.report import SubagentReport, select_tools

PROMETHEUS_PROMPT = """You are a Prometheus specialist for Kafka incidents.
Use only PromQL queries. Report each finding with the actual numbers as evidence.
First check that the exporter is being scraped (up{job="kafka-exporter"});
if it is down, say all other zeros are unreliable.
Set status: "unavailable" if Prometheus could not be reached or returned errors;
"partial" if only some queries succeeded; otherwise "ok".
List anything you could not check. Do not guess about Kafka internals or application code."""

PROMETHEUS_TOOLS = {"query_prometheus"}


def make_prometheus_subagent(llm, all_tools):
    """Own prompt, only the Prometheus tool, structured report out."""
    tools = [t for t in all_tools if t.name in PROMETHEUS_TOOLS]      # least privilege
    print(f"[prometheus:make_prometheus_subagent] tools given: {[t.name for t in tools]}")
    agent = create_agent(llm, tools = select_tools(all_tools, PROMETHEUS_TOOLS), system_prompt=PROMETHEUS_PROMPT,
                         response_format=SubagentReport)
    print("[prometheus:make_prometheus_subagent] subagent built")
    return agent


if __name__ == "__main__":
    from subagents.subagent_test_utils import run_subagent_test
    asyncio.run(run_subagent_test(
        make_prometheus_subagent,
        "Alert: ConsumerLagHigh on orders-consumer. Check lag trend and throughput."))
