"""planning.py - B7: the plan schema, code checks and the plan node, shared by the graph and tests."""
from typing import Literal

from pydantic import BaseModel, Field

# Only these read-only tools may appear in a plan (code decides what's possible)
AllowedTool = Literal["get_consumer_lag", "describe_consumer_group", "query_prometheus"]

MAX_STEPS = 5
ALLOWED_GROUPS = {"orders-consumer"}          # groups this agent may look at


class PlanStep(BaseModel):
    step: str = Field(description="One check, a short sentence")
    tool: AllowedTool = Field(description="The read-only tool to use for this check")


class Plan(BaseModel):
    steps: list[PlanStep] = Field(description="3 to 5 checks, in order", max_length=5)


def make_plan_node(llm):
    """Factory: returns a node that writes a validated to-do list before investigating."""
    planner = llm.with_structured_output(Plan)        # schema enforced, Plan object back

    async def plan(state) -> dict:
        print("[plan] STARTED +======================")
        prompt = (f"Alert: {state['alert']}\n"
                  "Write an investigation plan of 3 to 5 read-only checks.")
        result = await planner.ainvoke(prompt)          # raises if the shape is wrong
        steps = validate_plan(result, alert_group="orders-consumer")
        plan = [{"step": s.step, "tool": s.tool, "status": "todo", "finding": ""} for s in steps]
        plan_text = format_plan(plan)
        print(f"[plan] saved this plan as a message:\n{plan_text}")
        return {"plan": plan, "messages": [("user", plan_text)]}# saved once, so history stays consistent
    return plan


def validate_plan(plan: Plan, alert_group: str) -> list[PlanStep]:
    """Code checks after planning: rules the schema can't express."""
    print(f"[validate] checking {len(plan.steps)} step(s)")

    # 1. The alert's group must be one we're allowed to investigate
    if alert_group not in ALLOWED_GROUPS:
        raise ValueError(f"group {alert_group} is not allowed")

    # 2. Drop exact duplicate steps
    seen, steps = set(), []
    for s in plan.steps:
        key = (s.tool, s.step.lower())
        if key in seen:
            print(f"[validate] dropped duplicate: {s.step}")
            continue
        seen.add(key)
        steps.append(s)

    # 3. Cap the number of steps
    if len(steps) > MAX_STEPS:
        print(f"[validate] trimming {len(steps)} steps to {MAX_STEPS}")
        steps = steps[:MAX_STEPS]

    # 4. A lag alert plan must check lag    
    if not any(s.tool == "get_consumer_lag" for s in steps):
        raise ValueError("plan never checks consumer lag")

    print(f"[validate] OK, {len(steps)} step(s) kept")
    return steps


def update_plan(plan: list[dict], tool_messages: list) -> list[dict]:
    """Mark the first matching todo step done for each tool result."""
    new = [dict(p) for p in plan]                    # copy, never edit state in place
    for msg in tool_messages:
        for p in new:
            if p["status"] == "todo" and p["tool"] == msg.name:
                p["status"] = "done"
                p["finding"] = str(msg.content)[:120]    # short evidence for this step
                print(f"[update_plan] done: {p['step'][:60]}")
                break
    return new

def format_plan(plan: list[dict]) -> str:
    """Turn the plan in state into text the model can read."""
    if not plan:
        return ""
    lines = ["Investigation plan (work through it in order):"]
    for i, p in enumerate(plan, 1):
        lines.append(f"{i}. [{p['status']}] {p['step']} (tool: {p['tool']})")
    return "\n".join(lines)

