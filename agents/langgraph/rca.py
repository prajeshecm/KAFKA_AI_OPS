"""rca.py - B10: structured root cause analysis (RCA) with counter-evidence.

Why a schema:
    - Code can check it (tests, evals, Slack, tickets); free text can't be checked reliably.
    - Required counter_evidence and alternatives force the model to argue against its own story.

Two layers of checking:
    - Pydantic (here): shape and hard rules, checked on every run.
    - Evals (later, B20a): substance, e.g. is the root cause right for the injected fault.
"""
from typing import Literal

from pydantic import BaseModel, Field, model_validator

Source = Literal["kafka", "prometheus", "supervisor"]

KnownTool = Literal["describe_consumer_group", "get_consumer_lag", "query_prometheus", "subagent_report"]


class Evidence(BaseModel):
    """One observed fact, traceable to a tool call."""
    source: Source = Field(description="Which report it came from")
    tool: KnownTool = Field(description="Name of the tool called. Never a query: put queries in observation")
    observation: str = Field(description="The actual value seen, e.g. 'state=EMPTY, active_members=0'")


class CounterEvidence(BaseModel):
    """A fact that argues AGAINST the root cause, and why it doesn't overturn it."""
    evidence: Evidence
    why_not_decisive: str = Field(description="Why this fact does not change the conclusion; "
                                               "leave empty if you cannot explain it")


class Alternative(BaseModel):
    """Another cause that was considered and ruled out (differential diagnosis)."""
    cause: str = Field(description="e.g. 'producer spike', 'hot partition', 'broker down'")
    ruled_out_by: str = Field(description="The observation that rules it out")


class RootCauseReport(BaseModel):
    """Final output of the diagnose node."""
    summary: str = Field(description="One sentence a pager can show")
    category: Literal["consumer_down", "consumer_slow", "rebalance_loop",
                      "producer_spike", "broker_issue", "unknown"]
    root_cause: str
    evidence_for: list[Evidence] = Field(min_length=1)
    counter_evidence: list[CounterEvidence] = Field(default_factory=list)
    alternatives_ruled_out: list[Alternative] = Field(default_factory=list)
    could_not_check: list[str] = Field(default_factory=list)
    confidence: Literal["low", "medium", "high"]
    next_steps: list[str] = Field(min_length=1, max_length=5)

    @model_validator(mode="after")
    def check_rules(self):
        """Hard rules the model must not break; violations raise ValidationError."""
        print(f"[rca:check_rules] category={self.category}, confidence={self.confidence}, "
              f"evidence={len(self.evidence_for)}, counter={len(self.counter_evidence)}")

        # Rule 1: evidence is tool output only, never the skill or a runbook
        for ev in self.evidence_for + [c.evidence for c in self.counter_evidence]:
            if "skill" in ev.tool.lower() or "step" in ev.tool.lower():
                raise ValueError(f"evidence must come from a tool, not '{ev.tool}'")

        # Rule 2: high confidence is not allowed with unexplained counter-evidence
        unexplained = [c for c in self.counter_evidence if not c.why_not_decisive.strip()]
        if self.confidence == "high" and unexplained:
            raise ValueError(f"confidence=high but {len(unexplained)} counter-evidence item(s) unexplained")

        # Rule 3: an unknown cause can't be high or medium confidence
        if self.category == "unknown" and self.confidence != "low":
            raise ValueError("category=unknown requires confidence=low")

        KNOWN_TOOLS = {"describe_consumer_group", "get_consumer_lag", "query_prometheus", "subagent_report"}

        # Rule 4: evidence must name a real tool; the query or value goes in observation
        for ev in self.evidence_for + [c.evidence for c in self.counter_evidence]:
            if ev.tool not in KNOWN_TOOLS:
                raise ValueError(f"evidence.tool must be one of {sorted(KNOWN_TOOLS)}, got '{ev.tool[:60]}'. "
                                 f"Put queries and values in observation.")
        print("[rca:check_rules] all rules passed")
        return self


def render_markdown(r: RootCauseReport) -> str:
    """Turn the report into readable markdown for humans (Slack, README, terminal)."""
    print(f"[rca:render_markdown] rendering {r.category} report")
    lines = [f"## {r.summary}", "", f"**Root cause ({r.category}, confidence {r.confidence}):** {r.root_cause}", "",
             "**Evidence:**"]
    lines += [f"- [{e.source}] `{e.tool}`: {e.observation}" for e in r.evidence_for]
    if r.counter_evidence:
        lines += ["", "**Counter-evidence:**"]
        lines += [f"- `{c.evidence.tool}`: {c.evidence.observation}. Not decisive because: {c.why_not_decisive}"
                  for c in r.counter_evidence]
    if r.alternatives_ruled_out:
        lines += ["", "**Ruled out:**"]
        lines += [f"- {a.cause}: {a.ruled_out_by}" for a in r.alternatives_ruled_out]
    if r.could_not_check:
        lines += ["", "**Could not check:**"] + [f"- {x}" for x in r.could_not_check]
    lines += ["", "**Next steps:**"] + [f"{i}. {s}" for i, s in enumerate(r.next_steps, 1)]
    return "\n".join(lines)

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
