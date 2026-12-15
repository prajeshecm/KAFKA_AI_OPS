"""routing.py - B8: deterministic triage after the parallel checks. Pure logic, no imports from the graph."""


def route_after_checks(state: dict) -> str:
    """Escalate to the supervisor on missing data, low confidence, or a missing report."""
    print("[routing:route_after_checks] STARTED +======================")
    reports = state.get("reports", [])

    # 1. Data problems first: anything not "ok" (a missing status counts as not ok)
    not_ok = [r["area"] for r in reports if r.get("status") != "ok"]
    if not_ok:
        print(f"[routing:route_after_checks] status not ok from {not_ok} -> supervisor")
        return "supervisor"

    # 2. Low confidence in the conclusion
    low = [r["area"] for r in reports if r["confidence"] == "low"]
    if low:
        print(f"[routing:route_after_checks] low confidence from {low} -> supervisor")
        return "supervisor"

    # 3. A subagent failed to report at all
    if len(reports) < 2:
        print("[routing:route_after_checks] a report is missing -> supervisor")
        return "supervisor"

    print("[routing:route_after_checks] reports are clear -> diagnose")
    return "diagnose"
