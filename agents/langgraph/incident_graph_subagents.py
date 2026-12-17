
import os
from pathlib import Path
import sys
import json
import asyncio
import operator
from typing import Annotated, TypedDict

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
import json
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_core.exceptions import OutputParserException
from pydantic import ValidationError

from rca import RootCauseReport, Evidence, render_markdown

MAX_RCA_RETRIES = 2

THREAD_ID = "incident-sub-018"          # one thread per incident


# ---------------------------------------------------------------
# State
# ---------------------------------------------------------------
class IncidentState(TypedDict):
    alert: str
    messages: Annotated[list, add_messages]
    diagnosis: str
    reports: Annotated[list, operator.add]     # operator.add is the reducer ,parallel nodes each add a report; lists are joined
    rca: dict | None

# ---------------------------------------------------------------
# Diagnose: combine the specialist reports
# ---------------------------------------------------------------
DIAGNOSE_PROMPT = """You are the incident lead. Combine the specialist reports into one diagnosis.
Rules: live Kafka state wins for the current situation; Prometheus wins for trends.
State the root cause, the evidence for it, what could not be checked, and your confidence.

Return a RootCauseReport.
- evidence_for: facts from the reports, each naming the tool that produced it. Never cite a skill or runbook.
- counter_evidence: facts that argue AGAINST your root cause. For each, say why it is not decisive.
  If you cannot explain one, confidence must not be high.
- alternatives_ruled_out: at least the most likely other cause, with the observation that rules it out.
- category: pick one from the list; if the evidence does not support a cause, use unknown with low confidence.
- next_steps: at most 5, read-only checks before any action.
- summary must agree with evidence_for (e.g. if lag is flat, don't call it growing).
- counter_evidence is a fact against the root cause; a failed check goes in could_not_check, not counter_evidence.
"""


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


def make_diagnose_node_rca(llm):
    """Factory: diagnose node that returns a validated RootCauseReport."""
    structured = llm.with_structured_output(RootCauseReport, include_raw=True)    # model must fill the schema
    print("[diagnose:make_diagnose_node_rca] built with structured output")


    async def diagnose(state) -> dict:
        print("[diagnose:make_diagnose_node_rca] STARTED +======================")
        reports = state.get("reports", [])
        print(f"[diagnose:diagnose] combining {len(reports)} report(s): {[r['area'] for r in reports]}")

        # Step 1: the base conversation, the same on every attempt
        base = [SystemMessage(DIAGNOSE_PROMPT),
                HumanMessage(f"Alert: {state['alert']}\n\nSpecialist reports:\n{json.dumps(reports, indent=2)}")]
        messages, last_error = list(base), ""

        # Step 2: try, then retry with the exact validation error (bounded)
        for attempt in range(1, MAX_RCA_RETRIES + 2):
            try:
                #report = await structured.ainvoke(messages)       # check_rules runs inside here
                result = await structured.ainvoke(messages)
                if result["parsing_error"] is not None:
                    raw = result["raw"]
                    print(f"[diagnose:diagnose] RAW tool_calls: {str(raw.tool_calls)[:1500]}")
                    print(f"[diagnose:diagnose] stop_reason: {raw.response_metadata.get('stop_reason')}")
                    raise result["parsing_error"]          # same retry path as before
                report = result["parsed"]
                print(f"[diagnose:diagnose] attempt {attempt}: valid RCA, category={report.category}, "
                      f"confidence={report.confidence}")
                break
            except (ValidationError, OutputParserException, ValueError) as e:
                last_error = str(e)
                print(f"[diagnose:diagnose] attempt {attempt}: REJECTED: {last_error[:200]}")
                messages = base + [HumanMessage(
                    f"Your previous answer was rejected by validation:\n{last_error[:800]}\n"
                    f"Fix exactly what the error says and answer again.")]
        else:
            # Step 3: retry budget spent, so fall back safely and never send an invalid report
            report = build_fallback_rca(reports, last_error)

        # Step 4: the object is the source of truth; markdown is a view of it
        print(f"[diagnose:diagnose] final evidence: {[e.model_dump() for e in report.evidence_for]}")
        markdown = render_markdown(report)
        print(f"[diagnose:diagnose] saving RCA ({len(markdown)} chars markdown)")
        return {"rca": report.model_dump(), "diagnosis": markdown}

    return diagnose


def build_fallback_rca(reports: list, error: str) -> RootCauseReport:
    """Safe report used when the model can't produce a valid RCA within the retry budget.

    Args:
        reports (list): The specialist reports from state.
        error (str): The last validation error, kept for debugging.

    Returns:
        RootCauseReport: category=unknown, confidence=low, raw findings as evidence.
    """
    print(f"[diagnose:build_fallback_rca] building fallback, last error: {error[:120]}")
    evidence = [
        Evidence(source=r["area"] if r["area"] in ("kafka", "prometheus", "supervisor") else "supervisor",
                 tool="subagent_report", observation=f["evidence"][:300])
        for r in reports for f in r.get("findings", [])
    ] or [Evidence(source="supervisor", tool="subagent_report", observation="no findings in any report")]
    return RootCauseReport(
        summary="Automated RCA failed validation: review the raw specialist reports",
        category="unknown", root_cause="Not determined (RCA output failed validation)",
        evidence_for=evidence, confidence="low",
        could_not_check=[f"RCA validation error: {error[:300]}"],
        next_steps=["Review the raw specialist reports", "Check the diagnose prompt against the validation error"],
    )
# ---------------------------------------------------------------
# Build the graph: fan-out to two subagents, join at diagnose
# ---------------------------------------------------------------
async def build_graph(checkpointer=None):
    print("[build] building graph started ==========")
    ENV_FILE = Path(__file__).resolve().parents[2] / ".env"

    #llm = init_chat_model(os.environ["ANTHROPIC_MODEL"], model_provider="anthropic")
    from dotenv import load_dotenv
    loaded = load_dotenv(ENV_FILE)
    print(f"[graph:module] .env loaded={loaded} from {ENV_FILE}")
    model = os.environ.get("ANTHROPIC_MODEL")
    print(f"[graph:build_graph] ANTHROPIC_MODEL={model} from {ENV_FILE}")
    if not model:
        raise RuntimeError(f"[graph:build_graph] ANTHROPIC_MODEL is not set: add it to {ENV_FILE}") #fail fast with a clear message instead of a bare KeyError:
    print(f"[graph:build_graph] model = {model}")

    llm = init_chat_model(model, model_provider="anthropic")
    tools = await load_mcp_tools_safe()
    print(f"[build] {len(tools)} tool(s) loaded from MCP")

    builder = StateGraph(IncidentState)
    # Build each subagent ONCE (single source of truth)
    kafka_agent = make_kafka_subagent(llm, tools) # just creating the agent which will have the skill index loaded and systemp prompt says looks for skill/readme.md file
    prometheus_agent = make_prometheus_subagent(llm, tools)
    delegate_tools = make_delegate_tools(kafka_agent, prometheus_agent)

    builder.add_node("kafka_check", make_kafka_check_node(kafka_agent)) #actual agent invoke with task
    builder.add_node("prometheus_check", make_prometheus_check_node(prometheus_agent)) #actual agent invoke with task
    builder.add_node("triage", lambda state: {})
    builder.add_node("supervisor", make_supervisor_node(llm, delegate_tools)) # this is the place where using delegate_tools both the agents are really getting called and getting the response/confident from the subagents and returning it to the supervisor node
    builder.add_node("diagnose", make_diagnose_node_rca(llm))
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


import asyncio

_STUDIO_GRAPH = None                 # compiled graph, built on first request
_STUDIO_LOCK = asyncio.Lock()

# ---------------------------------------------------------------
# Build the studio_graph: for LangGraph Studio, which supplies its own persistence
# ---------------------------------------------------------------
async def make_studio_graph():
    """Factory for LangGraph Studio: build the graph once and reuse it.

    Returns:
        The compiled graph (no checkpointer; Studio supplies its own persistence).
    """
    global _STUDIO_GRAPH

    async with _STUDIO_LOCK:
        if _STUDIO_GRAPH is None:
            print("[graph:make_studio_graph] first request: building graph")
            _STUDIO_GRAPH = await build_graph(checkpointer=None)
        else:
            print("[graph:make_studio_graph] reusing cached graph")
    return _STUDIO_GRAPH

# ---------------------------------------------------------------
# Run one investigation
# ---------------------------------------------------------------
async def main():
    # [graph:module] load config at import, so every entry point works (CLI, tests, Studio)




    async with AsyncSqliteSaver.from_conn_string("checkpoints.db") as checkpointer:
        graph = await build_graph(checkpointer)

        # Draw the design (B8b): paste this text into mermaid.live to see it
        print("[graph:main] Mermaid:\n" + graph.get_graph().draw_mermaid())

        # Save the graph design as an image (B8b)
        from pathlib import Path

        DIAGRAM = Path(__file__).resolve().parents[2] / "docs" / "diagrams" / "graph_subagents.png"
        DIAGRAM.write_bytes(graph.get_graph().draw_mermaid_png())
        print(f"[graph:main] saved {DIAGRAM}")

        # [graph:main] save Mermaid text next to the PNG, for the README
        MMD = DIAGRAM.with_suffix(".mmd")
        MMD.write_text(graph.get_graph().draw_mermaid())
        print(f"[graph:main] saved {MMD}")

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
