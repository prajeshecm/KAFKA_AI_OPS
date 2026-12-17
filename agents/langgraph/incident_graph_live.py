"""incident_graph_live.py - B7: a hand-built LangGraph incident investigation with planning.

Flow: START -> plan -> investigate -> (tools -> investigate)* -> diagnose -> END
"""
import os
import sys
import json
import asyncio
from typing import Annotated, TypedDict

from dotenv import load_dotenv
from langchain.chat_models import init_chat_model
from langchain_core.messages import SystemMessage
from langgraph.graph import StateGraph, START, END
from langgraph.graph.message import add_messages
from langgraph.prebuilt import ToolNode
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from planning import make_plan_node, format_plan , update_plan


# The system prompt is set ONCE per thread and never changed afterwards:
# saved thinking blocks are signed against it, so editing it breaks the thread.
SYSTEM_PROMPT = """You are a Kafka on-call engineer investigating alerts with read-only tools.
Rules:
- Base every claim on tool results; say what you could not check.
- An empty or missing lag metric can mean no committed offsets yet (fresh cluster, no traffic),
  not a broken rule. Check topic offsets and group state before concluding something is broken.
- Distinguish 'healthy now', 'no data yet' and 'broken', and state your confidence."""

THREAD_ID = "incident-199"      # new thread: incident-004 holds a failed step from the old code

# Make agents/langchain importable, then reuse the retry-safe MCP loader
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "langchain"))
from lc_mcp_agent import load_mcp_tools_safe  # noqa: E402
print("[import] load_mcp_tools_safe imported")


# ---------------------------------------------------------------
# State: everything the graph knows about one incident
# ---------------------------------------------------------------
class IncidentState(TypedDict):
    alert: str
    messages: Annotated[list, add_messages]     # model + tool messages, appended by the reducer
    diagnosis: str                              # final root cause, set by the diagnose node
    plan: list[dict]                            # to-do list written by the plan node


# ---------------------------------------------------------------
# Node 1: the model decides what to check next
# ---------------------------------------------------------------
def make_investigate_node(llm_with_tools):
    """Factory: returns a node with the tool-aware model inside it."""
    print("[investigate] make_investigate_node started .....")

    async def investigate(state: IncidentState) -> dict:
        print("[investigate] STARTED +======================")
        messages = state["messages"]
        print(f"[investigate] sending {len(messages)} message(s) to the model")
        for i, m in enumerate(messages):
            text = m.content if isinstance(m.content, str) else str(m.content)
            print(f"[investigate] msg {i} type={m.type}: {text[:80]}")
        reply = await llm_with_tools.ainvoke(messages)      # model sees history + plan
        print(f"[investigate] model requested {len(reply.tool_calls)} tool call(s)")
        for call in reply.tool_calls:
            print(f"[investigate]   - {call['name']} {call['args']}")

        return {"messages": [reply]}                          # OUTSIDE the loop: always return

    return investigate


# ---------------------------------------------------------------
# Node 2: run the tool calls the model asked for
# ---------------------------------------------------------------
def make_tools_node(tools):
    """Factory: returns a node that executes tool calls via MCP."""
    tool_node = ToolNode(tools)                     # prebuilt: reads tool_calls, runs them, returns ToolMessages
    print(f"[build] ToolNode created with {len(tools)} tool(s)")

    async def run_tools(state: IncidentState, config) -> dict:
        print("[tools] STARTED +======================")
        last = state["messages"][-1]                # the model's latest reply
        print(f"[tools] running {len(last.tool_calls)} tool call(s)")
        result = await tool_node.ainvoke(state, config)   # pass the graph's runtime config along
        for msg in result["messages"]:
            print(f"[tools]   - {msg.name}: {str(msg.content)[:80]}")
        return result                               # {"messages": [ToolMessage, ...]}

    return run_tools



def track(state: IncidentState) -> dict:
    """Tick off plan steps covered by the latest tool results."""
    print("[track] STARTED +======================")
    msgs = state["messages"]
    # The latest tool results are the ToolMessages at the end of the history
    recent = []
    for m in reversed(msgs):
        if m.type != "tool":
            break
        recent.append(m)
    plan = update_plan(state.get("plan", []), recent)
    done = sum(p["status"] == "done" for p in plan)
    print(f"[track] plan progress: {done}/{len(plan)} done")
    return {"plan": plan}

# ---------------------------------------------------------------
# Router: tools or diagnose?
# ---------------------------------------------------------------
def route_after_investigate(state: IncidentState) -> str:
    print("[router] STARTED +======================")
    last = state["messages"][-1]
    if last.tool_calls:
        print(f"[router] {len(last.tool_calls)} tool call(s) -> tools")
        return "tools"
    print("[router] no tool calls -> diagnose")
    return "diagnose"


# ---------------------------------------------------------------
# Node 3: save the final answer as the diagnosis
# ---------------------------------------------------------------
def diagnose(state: IncidentState) -> dict:
    print("[diagnose] STARTED +======================")
    answer = state["messages"][-1].text             # text only, thinking blocks skipped
    print(f"[diagnose] saving diagnosis ({len(answer)} chars)")
    return {"diagnosis": answer}


# ---------------------------------------------------------------
# Build the graph
# ---------------------------------------------------------------
async def build_graph(checkpointer=None):
    """START -> plan -> investigate -> (tools -> investigate)* -> diagnose -> END."""
    print("[build] building graph started ==========")
    tools = await load_mcp_tools_safe()
    print(f"[build] {len(tools)} tool(s) loaded from MCP servers")
    llm = init_chat_model(os.environ["ANTHROPIC_MODEL"], model_provider="anthropic")
    print(f"[build] model and {len(tools)} tool(s) ready")

    builder = StateGraph(IncidentState)
    builder.add_node("plan", make_plan_node(llm))
    builder.add_node("investigate", make_investigate_node(llm.bind_tools(tools)))
    builder.add_node("tools", make_tools_node(tools))       # back to just returning result
    builder.add_node("track", track)                         # NEW: updates the plan
    builder.add_node("diagnose", diagnose)
    print("[build] 5 nodes added")

    builder.add_edge(START, "plan")
    builder.add_edge("plan", "investigate")
    builder.add_conditional_edges("investigate", route_after_investigate)   # tools or diagnose
    builder.add_edge("tools", "track")                       # was tools -> investigate
    builder.add_edge("track", "investigate")                 # loop back
    builder.add_edge("diagnose", END)
    print("[build] edges added")

    graph = builder.compile(checkpointer=checkpointer)
    print("[build] graph compiled")
    return graph


# ---------------------------------------------------------------
# Run one investigation
# ---------------------------------------------------------------
async def main():
    load_dotenv()
    print("[setup] .env loaded")

    # Durable checkpointer: state is saved to a file, so it survives the process ending
    async with AsyncSqliteSaver.from_conn_string("checkpoints.db") as checkpointer:
        print("[setup] SQLite checkpointer opened: checkpoints.db")

        graph = await build_graph(checkpointer)
        print("[setup] graph built")

        # Draw the design (B8b): paste this text into mermaid.live to see it
        print("[graph:main] Mermaid:\n" + graph.get_graph().draw_mermaid())

        # Save the graph design as an image (B8b)
        from pathlib import Path

        DIAGRAM = Path(__file__).resolve().parents[2] / "docs" / "diagrams" / "graph_singleagents.png"
        DIAGRAM.write_bytes(graph.get_graph().draw_mermaid_png())
        print(f"[graph:main] saved {DIAGRAM}")

        # [graph:main] save Mermaid text next to the PNG, for the README
        MMD = DIAGRAM.with_suffix(".mmd")
        MMD.write_text(graph.get_graph().draw_mermaid())
        print(f"[graph:main] saved {MMD}")

        # One thread per incident; the same thread_id continues the same incident
        config = {"configurable": {"thread_id": THREAD_ID},
                  "recursion_limit": 15}                     # hard cap on steps
        print(f"[run] thread_id = {THREAD_ID}")

        # Before running: does this thread already have saved state?
        existing = await graph.aget_state(config)
        saved = len(existing.values.get("messages", []))
        print(f"[resume-check] saved messages={saved} next={existing.next}")

        if existing.next:
            # Interrupted run: a step is still pending, so continue from the last checkpoint
            start = None
            print(f"[run] RESUMING interrupted run at {existing.next}")
        elif saved == 0:
            # New thread: send the system prompt once, at the start
            start = {"alert": "ConsumerLagHigh on orders-consumer",
                     "messages": [SystemMessage(SYSTEM_PROMPT),
                                  ("user", "Alert: ConsumerLagHigh on orders-consumer. Investigate the cause.")],
                     "diagnosis": "",
                     "plan": []}
            print("[run] new thread: system prompt added")
        else:
            # Finished thread: add only a follow-up; the system prompt is already saved
            start = {"messages": [("user", "Check again: is the lag still there?")]}
            print("[run] existing thread: follow-up appended to saved history")

        final = await graph.ainvoke(start, config=config)
        print(f"\n[run] finished with {len(final['messages'])} messages")
        print(f"[run] DIAGNOSIS:\n{final.get('diagnosis', '')[:300]}")

        # Walk the saved checkpoints, newest first
        print("\n[history] checkpoints saved for this thread:")
        async for snap in graph.aget_state_history(config):
            print(f"[checkpoint] id={snap.config['configurable']['checkpoint_id'][:8]} "
                  f"step={snap.metadata.get('step')} next={snap.next} "
                  f"messages={len(snap.values.get('messages', []))} "
                  f"saved={snap.created_at}")


def dump_messages(messages) -> str:
    """Convert LangChain messages to pretty JSON for printing (debug helper)."""
    out = []
    for m in messages:
        if hasattr(m, "model_dump"):                   # a real message object (HumanMessage, AIMessage...)
            out.append(m.model_dump(exclude_none=True))
        else:                                          # a plain tuple like ("user", "...")
            out.append({"role": m[0], "content": m[1]})
    return json.dumps(out, indent=2, default=str)     # default=str handles anything not JSON-native


if __name__ == "__main__":
    asyncio.run(main())
