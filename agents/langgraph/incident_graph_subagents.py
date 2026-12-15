
import os
import sys
import json
import asyncio
import operator
from typing import Annotated, TypedDict

from dotenv import load_dotenv
from langchain.chat_models import init_chat_model
from langgraph.graph import StateGraph, START, END
from langgraph.graph.message import add_messages
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from subagents.nodes import make_kafka_check_node, make_prometheus_check_node
from subagents.supervisor import make_supervisor_node

# Reuse the retry-safe MCP loader from agents/langchain
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "langchain"))
from lc_mcp_agent import load_mcp_tools_safe
from subagents.routing import route_after_checks
from subagents.kafka_agent import make_kafka_subagent
from subagents.prometheus_agent import make_prometheus_subagent
from subagents.delegate import make_delegate_tools


THREAD_ID = "incident-sub-010"          # one thread per incident


# ---------------------------------------------------------------
# State
# ---------------------------------------------------------------
class IncidentState(TypedDict):
    alert: str
    messages: Annotated[list, add_messages]
    diagnosis: str
    reports: Annotated[list, operator.add]     # operator.add is the reducer ,parallel nodes each add a report; lists are joined


# ---------------------------------------------------------------
# Diagnose: combine the specialist reports
# ---------------------------------------------------------------
DIAGNOSE_PROMPT = """You are the incident lead. Combine the specialist reports into one diagnosis.
Rules: live Kafka state wins for the current situation; Prometheus wins for trends.
State the root cause, the evidence for it, what could not be checked, and your confidence."""


def make_diagnose_node(llm):
    """Factory: returns a node that combines all subagent reports into a diagnosis."""
    async def diagnose(state: IncidentState) -> dict:
        print("[diagnose:make_diagnose_node] STARTED +======================")
        reports = state.get("reports", [])
        print(f"[diagnose:make_diagnose_node] combining {len(reports)} report(s): {[r['area'] for r in reports]}")
        prompt = f"Alert: {state['alert']}\n\nReports:\n{json.dumps(reports, indent=2)}"
        reply = await llm.ainvoke([("system", DIAGNOSE_PROMPT), ("user", prompt)])
        print(f"[diagnose:make_diagnose_node] saving diagnosis ({len(reply.text)} chars)")
        return {"diagnosis": reply.text}
    return diagnose



# ---------------------------------------------------------------
# Build the graph: fan-out to two subagents, join at diagnose
# ---------------------------------------------------------------
async def build_graph(checkpointer=None):
    print("[build] building graph started ==========")
    tools = await load_mcp_tools_safe()
    print(f"[build] {len(tools)} tool(s) loaded from MCP")
    llm = init_chat_model(os.environ["ANTHROPIC_MODEL"], model_provider="anthropic")

    builder = StateGraph(IncidentState)
    # Build each subagent ONCE (single source of truth)
    kafka_agent = make_kafka_subagent(llm, tools) # just creating the agent which will have the skill index loaded and systemp prompt says looks for skill/readme.md file
    prometheus_agent = make_prometheus_subagent(llm, tools)
    delegate_tools = make_delegate_tools(kafka_agent, prometheus_agent)

    builder.add_node("kafka_check", make_kafka_check_node(kafka_agent)) #actual agent invoke with task
    builder.add_node("prometheus_check", make_prometheus_check_node(prometheus_agent)) #actual agent invoke with task
    builder.add_node("triage", lambda state: {})
    builder.add_node("supervisor", make_supervisor_node(llm, delegate_tools)) # this is the place where using delegate_tools both the agents are really getting called and getting the response/confident from the subagents and returning it to the supervisor node
    builder.add_node("diagnose", make_diagnose_node(llm))
    print("[build] 5 nodes added")

    builder.add_edge(START, "kafka_check")
    builder.add_edge(START, "prometheus_check")
    builder.add_edge(["kafka_check", "prometheus_check"], "triage")     # join here now
    builder.add_conditional_edges("triage", route_after_checks, ["supervisor", "diagnose"])     # supervisor or diagnose
    builder.add_edge("supervisor", "diagnose")
    builder.add_edge("diagnose", END)

    """builder.add_edge(START, "kafka_check")                    # two edges from START = parallel
    builder.add_edge(START, "prometheus_check")
    builder.add_edge(["kafka_check", "prometheus_check"], "diagnose")   # join: wait for BOTH
    builder.add_edge("diagnose", END)"""
    print("[build] edges added: parallel fan-out, then join")

    graph = builder.compile(checkpointer=checkpointer)
    print("[build] graph compiled")
    return graph


# ---------------------------------------------------------------
# Run one investigation
# ---------------------------------------------------------------
async def main():
    load_dotenv()
    print("[setup] .env loaded")

    async with AsyncSqliteSaver.from_conn_string("checkpoints.db") as checkpointer:
        graph = await build_graph(checkpointer)

        # Draw the design (B8b): paste this text into mermaid.live to see it
        print("[graph:main] Mermaid:\n" + graph.get_graph().draw_mermaid())

        # Save the graph design as an image (B8b)
        from pathlib import Path

        DIAGRAM = Path(__file__).resolve().parents[2] / "docs" / "diagrams" / "graph_subagents.png"
        DIAGRAM.write_bytes(graph.get_graph().draw_mermaid_png())
        print(f"[graph:main] saved {DIAGRAM}")

        config = {"configurable": {"thread_id": THREAD_ID}, "recursion_limit": 15}
        existing = await graph.aget_state(config)
        if existing.values:
            print(f"[run] thread {THREAD_ID} already has state; change THREAD_ID for a fresh run")
            return

        start = {"alert": "ConsumerLagHigh on orders-consumer",
                 "messages": [],
                 "diagnosis": "",
                 "reports": []}
        print(f"[run] new thread {THREAD_ID}: starting")

        final = await graph.ainvoke(start, config=config)
        print(f"\n[run] reports collected: {len(final['reports'])}")
        print(f"[run] DIAGNOSIS:\n{final['diagnosis']}")


if __name__ == "__main__":
    asyncio.run(main())
