"""delegate.py - B8: wrap each subagent as a tool the supervisor can call."""
from langchain_core.tools import tool

from subagents.kafka_agent import make_kafka_subagent
from subagents.prometheus_agent import make_prometheus_subagent


def make_delegate_tools(llm, all_tools):
    """Build both subagents once, and return one tool per subagent for the supervisor."""
    kafka_agent = make_kafka_subagent(llm, all_tools)
    prometheus_agent = make_prometheus_subagent(llm, all_tools)
    print("[delegate] both subagents built")

    @tool
    async def ask_kafka(task: str) -> str:
        """Ask the Kafka specialist about LIVE consumer state: lag per partition,
        group state and active members. Write a self-contained task that names the consumer group."""
        print(f"[delegate] -> kafka: {task}")
        result = await kafka_agent.ainvoke({"messages": [("user", task)]})
        report = result["structured_response"]                    # only the summary leaves
        print(f"[delegate] <- kafka: {len(report.findings)} finding(s), "
              f"confidence={report.confidence}, private messages={len(result['messages'])}")
        return report.model_dump_json()

    @tool
    async def ask_prometheus(task: str) -> str:
        """Ask the Prometheus specialist about TRENDS: lag over time, produce and consume
        rates, exporter health. Write a self-contained task that names the group and topic."""
        print(f"[delegate] -> prometheus: {task}")
        result = await prometheus_agent.ainvoke({"messages": [("user", task)]})
        report = result["structured_response"]
        print(f"[delegate] <- prometheus: {len(report.findings)} finding(s), "
              f"confidence={report.confidence}, private messages={len(result['messages'])}")
        return report.model_dump_json()

    print("[delegate] tools ready: ask_kafka, ask_prometheus")
    return [ask_kafka, ask_prometheus]
