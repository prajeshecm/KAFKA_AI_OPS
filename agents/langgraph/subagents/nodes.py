"""nodes.py - B8: subagents as graph nodes (deterministic, run in parallel)."""
from subagents.kafka_agent import make_kafka_subagent
from subagents.prometheus_agent import make_prometheus_subagent


def make_kafka_check_node(llm, all_tools):
    """Factory: builds the Kafka subagent once and returns a graph node that runs it."""
    agent = make_kafka_subagent(llm, all_tools)

    async def kafka_check(state) -> dict:
        print("[kafka_check] STARTED +======================")
        # Fixed, self-contained task written by code, not by a model
        task = (f"{state['alert']}. Check lag per partition and the consumer group state "
                f"for orders-consumer.")
        print(f"[kafka_check] task: {task}")
        result = await agent.ainvoke({"messages": [("user", task)]})
        report = result["structured_response"]
        print(f"[kafka_check] report: {len(report.findings)} finding(s), "
              f"confidence={report.confidence}, private messages={len(result['messages'])}")
        return {"reports": [report.model_dump()]}      # a list, so the reducer can join it
    return kafka_check


def make_prometheus_check_node(llm, all_tools):
    """Factory: builds the Prometheus subagent once and returns a graph node that runs it."""
    agent = make_prometheus_subagent(llm, all_tools)

    async def prometheus_check(state) -> dict:
        print("[prometheus_check] STARTED +======================")
        task = (f"{state['alert']}. Check exporter health first, then the lag trend over the "
                f"last hour and the produce versus consume rate for orders-consumer.")
        print(f"[prometheus_check] task: {task}")
        result = await agent.ainvoke({"messages": [("user", task)]})
        report = result["structured_response"]
        print(f"[prometheus_check] report: {len(report.findings)} finding(s), "
              f"confidence={report.confidence}, private messages={len(result['messages'])}")
        return {"reports": [report.model_dump()]}
    return prometheus_check
