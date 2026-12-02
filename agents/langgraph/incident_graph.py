from typing import Annotated, TypedDict
from langgraph.graph.message import add_messages   # reducer: appends messages instead of replacing


class IncidentState(TypedDict):
    """Everything the graph knows about one incident, passed from node to node."""
    alert: str                                    # what fired, e.g. "ConsumerLagHigh on orders-consumer"
    messages: Annotated[list, add_messages]       # chat history with the model; new messages are appended
    evidence: list                                # facts gathered from tools
    diagnosis: str                                # the final root cause, filled in at the end


from langgraph.graph import StateGraph, START, END


def gather_evidence(state: IncidentState) -> dict:
    """Node 1: add one new fact per visit (fake for now)."""
    all_facts = ["total lag 73080 on orders-1p", "group state EMPTY, 0 members"]
    next_fact = all_facts[len(state["evidence"])]             # pick the next fact we don't have yet
    print(f"[node gather] visit {len(state['evidence']) + 1}: adding '{next_fact}'")
    return {"evidence": state["evidence"] + [next_fact]}      # return the full new list                         # only the fields this node changes


def diagnose(state: IncidentState) -> dict:
    """Node 2: turn the evidence into a diagnosis (simple rule for now; the model comes later)."""
    print(f"[node diagnose] evidence received: {state['evidence']}")
    if any("EMPTY" in fact for fact in state["evidence"]):
        result = "Consumer group has no active members, so the backlog is not being processed."
    else:
        result = "Not enough evidence to decide."
    print(f"[node diagnose] diagnosis: {result}")
    return {"diagnosis": result}


def build_graph():
    """Wire the nodes together: START -> gather -> diagnose -> END."""
    builder = StateGraph(IncidentState)                 # the graph knows the state's shape
    print("[build] graph builder created")

    builder.add_node("gather", gather_evidence)
    builder.add_node("diagnose", diagnose)
    print("[build] 2 nodes added")

    builder.add_edge(START, "gather")                   # where the run begins
    builder.add_conditional_edges("gather", route_after_gather)
    builder.add_edge("diagnose", END)                   # where it stops
    print("[build] edges added, including 1 conditional edge")

    graph = builder.compile()                           # checks the wiring and makes it runnable
    print("[build] graph compiled")
    return graph

def route_after_gather(state: IncidentState) -> str:
    """Decide where to go next. Returns the NAME of the next node."""
    count = len(state["evidence"])
    print(f"[router] evidence count = {count}")
    if count >= 2:
        print("[router] enough evidence -> diagnose")
        return "diagnose"
    print("[router] not enough evidence -> gather again")
    return "gather"

"""if __name__ == "__main__":
    # Build one example state by hand to see its shape
    state: IncidentState = {
        "alert": "ConsumerLagHigh on orders-consumer",
        "messages": [],
        "evidence": [],
        "diagnosis": "",
    }
    print(f"[state] keys = {list(state.keys())}")
    print(f"[state] alert = {state['alert']}")
    print(f"[state] evidence so far = {state['evidence']}")"""

if __name__ == "__main__":
    graph = build_graph()

    start = {"alert": "ConsumerLagHigh on orders-consumer", "messages": [], "evidence": [], "diagnosis": ""}
    print("[run] invoking graph")

    final = graph.invoke(start)                         # runs every node in order
    print(f"[run] final diagnosis = {final['diagnosis']}")
    print(f"[run] final evidence  = {final['evidence']}")
