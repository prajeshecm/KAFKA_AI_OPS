"""report.py - the structured report every subagent returns to the supervisor."""
from typing import Literal
from pydantic import BaseModel, Field


class Finding(BaseModel):
    claim: str = Field(description="One conclusion, a short sentence")
    evidence: str = Field(description="The actual numbers or tool output behind it")


class SubagentReport(BaseModel):
    """Conclusions, not raw data."""
    area: Literal["prometheus", "kafka", "application", "supervisor"]
    findings: list[Finding] = Field(description="Each conclusion with its evidence")
    could_not_check: list[str] = Field(description="Checks that failed or had no data")
    confidence: Literal["low", "medium", "high"]
    status: Literal["ok", "partial", "unavailable"] = Field(description="ok = tools returned data; partial = some calls failed; unavailable = no data"
)

def select_tools(all_tools, allowed: set[str]):
    """Least privilege: keep only the tools this subagent is allowed to use."""
    chosen = [t for t in all_tools if t.name in allowed]
    print(f"[select_tools] allowed={sorted(allowed)}")
    missing = allowed - {t.name for t in chosen}
    print(f"[select_tools] all_tools={[t.name for t in all_tools]}")
    print(f"[select_tools] missing={sorted(missing)}")
    if missing:
        print(f"[select_tools] WARNING: expected tools not found: {sorted(missing)}")
    print(f"[select_tools] chosen={[t.name for t in chosen]}")
    return chosen
