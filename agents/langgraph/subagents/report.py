"""report.py - the structured report every subagent returns to the supervisor."""
from typing import Literal
from pydantic import BaseModel, Field


class Finding(BaseModel):
    claim: str = Field(description="One conclusion, a short sentence")
    evidence: str = Field(description="The actual numbers or tool output behind it")


class SubagentReport(BaseModel):
    """Conclusions, not raw data."""
    area: Literal["prometheus", "kafka", "application"]
    findings: list[Finding] = Field(description="Each conclusion with its evidence")
    could_not_check: list[str] = Field(description="Checks that failed or had no data")
    confidence: Literal["low", "medium", "high"]