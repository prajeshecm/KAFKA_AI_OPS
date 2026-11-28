"""
tool_loop.py - learning script (not used by the app).

Shows the raw tool-calling loop with the Anthropic SDK:
  1. Send the question plus tool descriptions to the model.
  2. The model replies with a tool request (stop_reason = "tool_use").
  3. OUR code runs the matching Python function.
  4. We send the result back; the model writes the final answer
     (stop_reason = "end_turn").
The model never runs anything itself. It only asks.
"""

import os
import json
from dotenv import load_dotenv          # reads key=value pairs from .env
from anthropic import Anthropic         # official Anthropic SDK

# ---------------------------------------------------------------
# Setup: load the API key and model id from agents/.env
# ---------------------------------------------------------------
load_dotenv()                            # searches upwards and finds agents/.env
client = Anthropic()                     # uses ANTHROPIC_API_KEY from the environment
model = os.environ["ANTHROPIC_MODEL"]    # model id kept in .env, so switching needs no code change
print(f"[setup] using model: {model}")


# ---------------------------------------------------------------
# The tool: a normal Python function.
# Fake data for now; the next step reads real lag from Kafka.
# ---------------------------------------------------------------
def get_consumer_lag(group: str) -> dict:
    """Return total and per-partition lag for a consumer group."""
    print(f"    [function] get_consumer_lag running for group={group}")
    return {"group": group, "total_lag": 1250, "partitions": {"0": 900, "1": 300, "2": 50}}


# ---------------------------------------------------------------
# Tool description: what the MODEL reads to decide when and how
# to call the tool. Name, purpose, and typed inputs (JSON Schema).
# ---------------------------------------------------------------
tools = [{
    "name": "get_consumer_lag",
    "description": "Get the current Kafka consumer lag for a consumer group, total and per partition.",
    "input_schema": {
        "type": "object",
        "properties": {
            "group": {"type": "string", "description": "Consumer group id"},
        },
        "required": ["group"],
    },
}]

# Registry: maps tool names to real functions.
# Only functions listed here can ever run. This is a basic safety gate.
registry = {"get_consumer_lag": get_consumer_lag}

# Conversation history. The model is stateless, so we resend all of it each step.
messages = [{"role": "user", "content": "Is the orders-consumer group lagging? Which partition is worst?"}]
print(f"[setup] question: {messages[0]['content']}")


# ---------------------------------------------------------------
# The agent loop. A hard cap of 5 steps stops runaway loops (and cost).
# ---------------------------------------------------------------
for step in range(5):
    print(f"\n========== STEP {step} ==========")
    print(f"[send] sending {len(messages)} messages to the model")

    # Call the model with the full history and the tool list
    response = client.messages.create(
        model=model,
        max_tokens=1000,                 # cap on reply length (and cost)
        tools=tools,
        messages=messages,
    )

    # What came back: why it stopped, what it cost, which block types it holds
    print(f"[recv] full response  = {response}")
    print(f"[recv] stop_reason = {response.stop_reason}")
    print(f"[recv] tokens: input={response.usage.input_tokens}, output={response.usage.output_tokens}")
    print(f"[recv] block types in reply: {[b.type for b in response.content]}")

    # Case 1: no tool requested, so this is the final answer
    if response.stop_reason != "tool_use":
        print("[done] final answer:")
        for block in response.content:
            if block.type == "text":     # print text only; skip thinking blocks
                print(block.text)
        break

    # Case 2: the model wants a tool.
    # Save its full reply (thinking + tool request) so the history stays complete.
    messages.append({"role": "assistant", "content": response.content})
    print("[history] added the model's tool request")

    # Run every tool the model asked for, and collect the results
    results = []
    for block in response.content:
        if block.type == "tool_use":     # only tool requests; ignore thinking and text
            print(f"[tool] model asked for: {block.name} with {block.input}")
            output = registry[block.name](**block.input)     # OUR code runs the function
            print(f"[tool] result: {output}")
            results.append({
                "type": "tool_result",
                "tool_use_id": block.id, # links this result to the model's request
                "content": json.dumps(output),
            })

    # Send the results back as a user message, then loop to call the model again
    messages.append({"role": "user", "content": results})
    print(f"[history] added {len(results)} tool result(s); looping back to the model")

else:
    # Runs only if the loop used all 5 steps without a final answer
    print("[stop] hit the step limit without a final answer")
