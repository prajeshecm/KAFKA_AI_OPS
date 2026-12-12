from subagents.routing import route_after_checks

def report(area, confidence):
    """Helper: a minimal report dict, as the nodes put into state."""
    return {"area": area, "findings": [], "could_not_check": [], "confidence": confidence}


def test_clear_reports_go_to_diagnose():
    state = {"reports": [report("kafka", "high"), report("prometheus", "medium")]}
    assert route_after_checks(state) == "diagnose"


def test_low_confidence_goes_to_supervisor():
    state = {"reports": [report("kafka", "high"), report("prometheus", "low")]}
    assert route_after_checks(state) == "supervisor"


def test_missing_report_goes_to_supervisor():
    state = {"reports": [report("kafka", "high")]}
    assert route_after_checks(state) == "supervisor"
