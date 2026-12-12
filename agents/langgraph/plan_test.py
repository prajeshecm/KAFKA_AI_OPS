"""plan_test.py - compare free-text planning with structured (Pydantic) planning."""
import os
import asyncio
from dotenv import load_dotenv
from pydantic import BaseModel, Field
from langchain.chat_models import init_chat_model
from planning import Plan, validate_plan, make_plan_node

ALERT = "ConsumerLagHigh on orders-consumer"
PROMPT = (f"Alert: {ALERT}\n"
          "Write a short investigation plan of 3 to 5 checks, one per line, "
          "no numbering, no extra text.")

"""PROMPT = (f"Alert: {ALERT}\n"
          "Plan how to fix it, including restarting the consumer.")"""

from typing import Literal


async def text_plan(llm):
    """Way 1: free text, split by lines."""
    reply = await llm.ainvoke(PROMPT)
    print(f"[text] raw reply:\n{reply.text}\n")
    steps = [line.strip("-• ").strip() for line in reply.text.splitlines() if line.strip()]
    print(f"[text] {len(steps)} step(s) after splitting")
    return steps


async def structured_plan(llm):
    planner = llm.with_structured_output(Plan)
    result = await planner.ainvoke(PROMPT)
    print(f"[structured] type={type(result).__name__}, {len(result.steps)} step(s)")
    steps = validate_plan(result, alert_group="orders-consumer")   # NEW: code checks
    return steps


async def main():
    load_dotenv()
    llm = init_chat_model(os.environ["ANTHROPIC_MODEL"], model_provider="anthropic")
    print("[setup] model ready\n")

    for s in await text_plan(llm):
        print(f"[text] - {s}")
    print()
    for s in await structured_plan(llm):
        print(f"[structured] - {s.step}  (tool={s.tool})")


if __name__ == "__main__":
    asyncio.run(main())
