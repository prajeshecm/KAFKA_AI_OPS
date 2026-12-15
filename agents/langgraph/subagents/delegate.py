"""delegate.py - B8: wrap each subagent as a tool the supervisor can call."""
from langchain_core.tools import tool

from subagents.kafka_agent import make_kafka_subagent
from subagents.prometheus_agent import make_prometheus_subagent
from langchain_core.tools import tool


def make_delegate_tools(kafka_agent, prometheus_agent):
    """Return one tool per injected subagent."""
    print("[delegate:make_delegate_tools] building tools for supervisor to call subagents")

    @tool
    async def ask_kafka(task: str) -> str:
        """Ask the Kafka specialist about LIVE consumer state: lag per partition,
        group state and active members. Write a self-contained task that names the consumer group."""
        print(f"[delegate:ask_kafka] -> kafka: {task}")
        result = await kafka_agent.ainvoke({"messages": [("user", task)]})
        report = result["structured_response"]
        print(f"[delegate:ask_kafka] <- kafka: status={report.status}, confidence={report.confidence}")
        return report.model_dump_json()

    @tool
    async def ask_prometheus(task: str) -> str:
        """Ask the Prometheus specialist about TRENDS: lag over time, produce and consume
        rates, exporter health. Write a self-contained task that names the group and topic."""
        print(f"[delegate:ask_prometheus] -> prometheus: {task}")
        result = await prometheus_agent.ainvoke({"messages": [("user", task)]})
        report = result["structured_response"]
        print(f"[delegate:ask_prometheus] <- prometheus: status={report.status}, confidence={report.confidence}")
        return report.model_dump_json()

    print("[delegate:make_delegate_tools] tools ready: ask_kafka, ask_prometheus")
    return [ask_kafka, ask_prometheus]
