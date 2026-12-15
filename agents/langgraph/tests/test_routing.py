"""test_routing.py - the supervisor triage rule. No LLM, no MCP."""
from subagents.routing import route_after_checks


def report(area, confidence, status="ok"):
    """Helper: a minimal report dict, as the nodes put into state."""
    return {"area": area, "status": status, "findings": [],
            "could_not_check": [], "confidence": confidence}


# --- existing tests (unchanged) ---
def test_clear_reports_go_to_diagnose():
    state = {"reports": [report("kafka", "high"), report("prometheus", "medium")]}
    assert route_after_checks(state) == "diagnose"


def test_low_confidence_goes_to_supervisor():
    state = {"reports": [report("kafka", "high"), report("prometheus", "low")]}
    assert route_after_checks(state) == "supervisor"


def test_missing_report_goes_to_supervisor():
    state = {"reports": [report("kafka", "high")]}
    assert route_after_checks(state) == "supervisor"


# --- new tests for the status field ---
def test_unavailable_with_high_confidence_goes_to_supervisor():
    # The exact bug from the escalation test: "highly confident Prometheus is down"
    state = {"reports": [report("kafka", "high"),
                         report("prometheus", "high", status="unavailable")]}
    assert route_after_checks(state) == "supervisor"


def test_partial_data_goes_to_supervisor():
    state = {"reports": [report("kafka", "high", status="partial"),
                         report("prometheus", "medium")]}
    assert route_after_checks(state) == "supervisor"


def test_report_without_status_is_treated_as_not_ok():
    # Fail-safe: an old or malformed report must not slip through as "clear"
    no_status = report("prometheus", "high")
    del no_status["status"]
    state = {"reports": [report("kafka", "high"), no_status]}
    assert route_after_checks(state) == "supervisor"
