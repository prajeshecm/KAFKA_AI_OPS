#"""test_rca.py - B10: RootCauseReport rules, fallback and rendering. No LLM, no network."""
import pytest
from pydantic import ValidationError

from incident_graph_subagents import build_fallback_rca
from rca import (RootCauseReport, Evidence, CounterEvidence, render_markdown)


def ev(tool="describe_consumer_group", source="kafka"):
    """Helper: one valid evidence item."""
    return Evidence(source=source, tool=tool, observation="state=EMPTY, active_members=0")


def make(**overrides):
    """Helper: a valid report; each test changes only what it is checking."""
    fields = dict(summary="consumer down", category="consumer_down", root_cause="no members",
                  evidence_for=[ev()], confidence="medium", next_steps=["check consumer logs"])
    fields.update(overrides)
    return RootCauseReport(**fields)


def test_valid_report_passes():
    assert make().category == "consumer_down"


def test_unknown_category_must_be_low_confidence():
    with pytest.raises(ValidationError, match="unknown requires confidence=low"):
        make(category="unknown", confidence="high")


def test_high_confidence_with_unexplained_counter_evidence_rejected():
    counter = CounterEvidence(evidence=ev(tool="query_prometheus", source="prometheus"), why_not_decisive="")
    with pytest.raises(ValidationError, match="unexplained"):
        make(confidence="high", counter_evidence=[counter])


def test_high_confidence_with_explained_counter_evidence_allowed():
    counter = CounterEvidence(evidence=ev(tool="query_prometheus", source="prometheus"),
                              why_not_decisive="producer stop does not explain members leaving")
    assert make(confidence="high", counter_evidence=[counter]).confidence == "high"


@pytest.mark.parametrize("bad_tool", ["consumer-lag-triage skill", "sum(kafka_consumergroup_lag)", "time()"])
def test_evidence_tool_must_be_a_known_tool(bad_tool):
    with pytest.raises(ValidationError, match="Input should be"):    # Literal type rejects it now
        make(evidence_for=[ev(tool=bad_tool)])


def test_evidence_required():
    with pytest.raises(ValidationError):
        make(evidence_for=[])


def test_at_most_five_next_steps():
    with pytest.raises(ValidationError):
        make(next_steps=[f"step {i}" for i in range(6)])


def test_fallback_is_valid_unknown_and_low():
    reports = [{"area": "kafka", "findings": [{"claim": "c", "evidence": "describe_consumer_group: EMPTY"}]}]
    fb = build_fallback_rca(reports, "evidence_for Field required")
    assert (fb.category, fb.confidence) == ("unknown", "low")
    assert "evidence_for Field required" in fb.could_not_check[0]


def test_fallback_with_no_findings_still_valid():
    fb = build_fallback_rca([], "boom")
    assert len(fb.evidence_for) == 1


def test_render_markdown_has_sections():
    counter = CounterEvidence(evidence=ev(tool="query_prometheus", source="prometheus"), why_not_decisive="x")
    md = render_markdown(make(counter_evidence=[counter]))
    for section in ("**Evidence:**", "**Counter-evidence:**", "**Next steps:**"):
        assert section in md
