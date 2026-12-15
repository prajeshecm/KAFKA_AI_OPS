"""Kafka specialist subagent (B8) with on-demand skills (B8a).

Responsibilities:
    - Investigate LIVE Kafka consumer state only (group state, members, lag per partition).
    - Return a typed SubagentReport; never take write actions.

Design:
    - Role and output contract stay in the prompt (short, always needed).
    - Procedures (how to triage lag) live in skills/ and load only when the task matches
      (progressive disclosure: index always, full SKILL.md on demand).
    - Built once in build_graph and injected (dependency injection), never rebuilt per call.
"""
from langchain.agents import create_agent

from subagents.report import SubagentReport
from subagents.report import select_tools
from skills.loader import skills_index, load_skill

# Least privilege: the only MCP tools this subagent may use (all read-only).
KAFKA_TOOLS = {"get_consumer_lag", "describe_consumer_group"}


def build_kafka_prompt() -> str:
    """Build the Kafka subagent system prompt.

    The prompt holds only the role, the rules and the skills index (level 1).
    Detailed lag steps are NOT here; they live in skills/consumer-lag-triage/SKILL.md.

    Returns:
        str: The full system prompt, including one line per available skill.
    """
    print("[kafka-agent:build_kafka_prompt] step 1: building prompt with skills index")
    prompt = f"""You are the Kafka specialist in an incident investigation.
            You check LIVE consumer state only: group state, members, lag per partition.
            You are read-only: never suggest you took an action.

            Before using any Kafka tool, check the skills list below. If a skill matches the task,
            call load_skill with its exact name FIRST and follow its steps, don'ts and output rules.

            Return a SubagentReport with area="kafka".
            - status describes TOOL EXECUTION only: ok = every tool call succeeded; partial = at least one tool call failed or timed out; unavailable = no tool call succeeded.
            - Something you could not check because no tool exists goes in could_not_check. It never changes status.
            - Status and confidence are separate: a tool outage is status, not low confidence.
            - Evidence is ONLY tool output (tool names and values), never a skill or its steps.

            {skills_index()}"""
    print(f"[kafka-agent:build_kafka_prompt] step 1 done: prompt is {len(prompt)} chars")
    return prompt


def make_kafka_subagent(llm, all_tools):
    """Build the Kafka subagent once, for the graph to inject where needed.

    Args:
        llm: The chat model shared by the graph (e.g. ChatAnthropic).
        all_tools (list): Every tool loaded from the MCP servers. This function
            filters it down to KAFKA_TOOLS (least privilege).

    Returns:
        A compiled agent. Call it with
        `await agent.ainvoke({"messages": [("user", task)]})`; the typed report
        is in `result["structured_response"]` (a SubagentReport).

    Raises:
        Nothing directly. A missing MCP tool is printed as a warning by
        select_tools; the agent is still built with the tools that exist.
    """
    # Step 2: keep only the allowed MCP tools (warns if one is missing)
    print(f"[kafka-agent:make_kafka_subagent] step 2: filtering {len(all_tools)} MCP tool(s) to {sorted(KAFKA_TOOLS)}")
    tools = select_tools(all_tools, KAFKA_TOOLS)

    # Step 3: add the local skill loader. It is not an MCP tool, so it is added
    # after the filter. It can only read skills on its own allow-list.
    tools = tools + [load_skill]
    print(f"[kafka-agent:make_kafka_subagent] step 3: tools given: {[t.name for t in tools]}")

    # Step 4: build the agent with structured output (SubagentReport)
    kafkaAgent = create_agent(
        llm,
        tools=tools,
        system_prompt=build_kafka_prompt(),
        response_format=SubagentReport,
    )
    print(f"[kafka-agent:make_kafka_subagent] step 4: subagent built")
    return kafkaAgent


# ---------------------------------------------------------------------------
# Standalone test: python3 -m subagents.kafka_agent   (run from agents/langgraph)
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import asyncio
    from subagents.subagent_test_utils import run_subagent_test

    # The same task the graph's kafka_check node sends, so this test matches real runs
    TASK = ("ConsumerLagHigh on orders-consumer. Check lag per partition "
            "and the consumer group state for orders-consumer.")

    print("[kafka-agent:test] starting standalone Kafka subagent test")
    asyncio.run(run_subagent_test(make_kafka_subagent, TASK))
    print("[kafka-agent:test] done")
