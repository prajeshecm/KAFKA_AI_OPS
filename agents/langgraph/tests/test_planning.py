"""test_planning.py - unit tests for the plan validator. No LLM needed."""
import pytest
from planning import Plan, PlanStep, validate_plan


def make_plan(*tools):
    """Helper: build a Plan with one step per tool name."""
    steps = [PlanStep(step=f"check {i}", tool=t) for i, t in enumerate(tools)]
    print(f"[test] plan with {len(steps)} step(s): {list(tools)}")
    return Plan(steps=steps)


def test_valid_plan_is_kept():
    plan = make_plan("get_consumer_lag", "describe_consumer_group")
    steps = validate_plan(plan, alert_group="orders-consumer")
    assert len(steps) == 2


def test_disallowed_group_is_rejected():
    plan = make_plan("get_consumer_lag")
    with pytest.raises(ValueError, match="not allowed"):        # must raise, or the test fails
        validate_plan(plan, alert_group="payments-consumer")
    print("[test] payments-consumer correctly rejected")


from pydantic import ValidationError


def test_plan_without_lag_check_is_rejected():
    plan = make_plan("describe_consumer_group", "query_prometheus")    # no get_consumer_lag , describe_consumer_group is a wrong tool name
    with pytest.raises(ValueError, match="never checks consumer lag"):
        validate_plan(plan, alert_group="orders-consumer")
    print("[test] plan without a lag check correctly rejected")


def test_unknown_tool_is_rejected_by_schema():
    # The schema itself refuses a tool outside the allowed Literal, before validate_plan runs
    with pytest.raises(ValidationError):
        PlanStep(step="restart it", tool="restart_consumer")
    print("[test] restart_consumer correctly rejected by the schema")
