"""kafka_agent.py - B8: Kafka subagent, Admin API tools only."""
import asyncio
from langchain.agents import create_agent
from subagents.report import SubagentReport, select_tools

KAFKA_PROMPT = """You are a Kafka specialist for consumer incidents.
Use only your Kafka tools: consumer lag and consumer group state.
Report each finding with the actual values as evidence.
Always state the group state (EMPTY, STABLE, rebalancing) and the active member count.
Set status: "unavailable" if your tools returned errors or status unavailable;
"partial" if only some calls succeeded; otherwise "ok".
List anything you could not check. Do not guess about metric trends or application code."""

KAFKA_TOOLS = {"get_consumer_lag", "describe_consumer_group"}


def make_kafka_subagent(llm, all_tools):
    """Own prompt, only the Kafka tools, structured report out."""
    tools = [t for t in all_tools if t.name in KAFKA_TOOLS]           # least privilege
    print(f"[kafka] tools given: {[t.name for t in tools]}")
    agent = create_agent(llm, tools = select_tools(all_tools, KAFKA_TOOLS), system_prompt=KAFKA_PROMPT,
                         response_format=SubagentReport)
    print("[kafka] subagent built")
    return agent


if __name__ == "__main__":
    from subagents.subagent_test_utils import run_subagent_test
    asyncio.run(run_subagent_test(
        make_kafka_subagent,
        "Alert: ConsumerLagHigh on orders-consumer. Check lag per partition and group state."))
