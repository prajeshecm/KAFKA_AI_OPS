"""supervisor.py - B8: model-driven follow-up, used only when triage escalates."""
import json
from langchain.agents import create_agent
from subagents.delegate import make_delegate_tools
from subagents.report import SubagentReport

SUPERVISOR_PROMPT = """You are the incident lead. Some specialist reports are missing,
low-confidence or in conflict. Ask the specialists sharp, self-contained follow-up
questions to resolve that. Ask at most 2 questions. Live Kafka state wins for the
current situation; Prometheus wins for trends. Report what you resolved and what you could not."""


def make_supervisor_node(llm, all_tools):
    """Factory: builds the supervisor once; it can call the subagents as tools."""
    agent = create_agent(llm, tools=make_delegate_tools(llm, all_tools),
                         system_prompt=SUPERVISOR_PROMPT, response_format=SubagentReport)
    print("[supervisor] built")

    async def supervisor(state) -> dict:
        print("[supervisor] STARTED +======================")
        task = (f"Alert: {state['alert']}\n"
                f"Reports so far:\n{json.dumps(state.get('reports', []), indent=2)}")
        result = await agent.ainvoke({"messages": [("user", task)]},
                                     config={"recursion_limit": 10})    # hard cap on its loop
        report = result["structured_response"]
        print(f"[supervisor] report: {len(report.findings)} finding(s), "
              f"confidence={report.confidence}, private messages={len(result['messages'])}")
        return {"reports": [report.model_dump()]}
    return supervisor
