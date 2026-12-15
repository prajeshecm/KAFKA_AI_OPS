"""supervisor.py - B8: model-driven follow-up, used only when triage escalates."""
import json
from langchain.agents import create_agent
from subagents.delegate import make_delegate_tools
from subagents.report import SubagentReport

SUPERVISOR_PROMPT = """You are the incident lead. Some specialist reports are missing,
low-confidence or in conflict. Ask the specialists sharp, self-contained follow-up
questions to resolve that. Ask at most 2 questions. Live Kafka state wins for the
current situation; Prometheus wins for trends. Report what you resolved and what you could not.

Do not re-ask a specialist whose report has status=unavailable:
its data source is down. Note it in could_not_check and spend follow-ups only on specialists that can answer.
"""


def make_supervisor_node(llm, delegate_tools):
    """Factory: the supervisor gets the injected delegate tools."""
    supervisorAgent = create_agent(llm, tools=delegate_tools,
                         system_prompt=SUPERVISOR_PROMPT, response_format=SubagentReport)
    print("[supervisor:make_supervisor_node] built") # delegate_tools here will have the injected subagents as tools, so the supervisor can call them as needed

    async def supervisor(state) -> dict:
        print("[supervisor:supervisor] STARTED +======================")
        task = (f"Alert: {state['alert']}\n"
                f"Reports so far:\n{json.dumps(state.get('reports', []), indent=2)}")
        result = await supervisorAgent.ainvoke({"messages": [("user", task)]},
                                     config={"recursion_limit": 10})    # hard cap on its loop
        report = result["structured_response"]
        print(f"[supervisor:supervisor] report: {len(report.findings)} finding(s), "
              f"confidence={report.confidence}, private messages={len(result['messages'])}")
        return {"reports": [report.model_dump()]}
    return supervisor
