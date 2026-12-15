"""nodes.py - B8: subagents as graph nodes (deterministic, run in parallel)."""
from rich.diagnose import report

from subagents.kafka_agent import make_kafka_subagent
from subagents.prometheus_agent import make_prometheus_subagent


def make_kafka_check_node(kafka_agent):
    """Factory: wraps an already-built Kafka subagent as a graph node."""
    async def kafka_check(state) -> dict:
        print("[nodes:make_kafka_check_node] STARTED +======================")
        task = (f"{state['alert']}. Check lag per partition and the consumer group state "
                f"for orders-consumer.")
        result = await kafka_agent.ainvoke({"messages": [("user", task)]})
        report = result["structured_response"]
        print(f"[nodes:make_kafka_check_node] report: status={report.status}, {len(report.findings)} finding(s), "
              f"confidence={report.confidence}, private messages={len(result['messages'])}")
        return {"reports": [report.model_dump()]}
    return kafka_check


def make_prometheus_check_node(prometheus_agent):
    """Factory: wraps an already-built Prometheus subagent as a graph node."""
    async def prometheus_check(state) -> dict:
        print("[nodes:make_prometheus_check_node] STARTED +======================")
        task = (f"{state['alert']}. Check exporter health first, then the lag trend over the "
                f"last hour and the produce versus consume rate for orders-consumer.")
        result = await prometheus_agent.ainvoke({"messages": [("user", task)]})
        report = result["structured_response"]
        print(f"[nodes:make_prometheus_check_node] report: status={report.status}, {len(report.findings)} finding(s), "
              f"confidence={report.confidence}, private messages={len(result['messages'])}")
        return {"reports": [report.model_dump()]}
    return prometheus_check
