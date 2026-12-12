
# ---------------------------------------------------------------
# route_after_checks: Route to supervisor if any subagent has low confidence or if a report is missing; otherwise go to diagnose
# ---------------------------------------------------------------
"""routing.py - B8: deterministic triage after the parallel checks. Pure logic, no imports from the graph."""

def route_after_checks(state: dict) -> str:
    """Escalate to the supervisor only on low confidence or a missing report."""
    print("[route_after_checks] STARTED +======================")
    reports = state.get("reports", [])
    low = [r["area"] for r in reports if r["confidence"] == "low"]
    if low:
        print(f"[route_after_checks] low confidence from {low} -> supervisor")
        return "supervisor"
    if len(reports) < 2:
        print("[route_after_checks] a report is missing -> supervisor")
        return "supervisor"
    print("[route_after_checks] reports are clear -> diagnose")
    return "diagnose"
