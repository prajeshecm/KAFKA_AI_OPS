import os
from dotenv import load_dotenv
from anthropic import Anthropic
import json
from confluent_kafka import Consumer, TopicPartition, ConsumerGroupTopicPartitions
from confluent_kafka.admin import AdminClient

def setup():
    """Load settings from agents/.env and create the API client."""
    load_dotenv()                           # reads ANTHROPIC_API_KEY and ANTHROPIC_MODEL
    client = Anthropic()                    # picks up the key automatically
    model = os.environ["ANTHROPIC_MODEL"]   # fails loudly if it's missing
    print(f"[setup] client ready, model = {model}")
    return client, model




def get_consumer_lag_mock(group: str) -> dict:
    """Return total and per-partition lag for a consumer group (fake data for now)."""
    print(f"    [tool fn] get_consumer_lag called with group={group}")
    partitions = {"0": 900, "1": 300, "2": 50}           # fake lag per partition
    result = {"group": group, "total_lag": sum(partitions.values()), "partitions": partitions}
    print(f"    [tool fn] returning {result}")
    return result




KAFKA_BOOTSTRAP = "localhost:9092"     # EXTERNAL listener: this script runs on your Mac, outside Docker
print(f"[config] KAFKA_BOOTSTRAP = {KAFKA_BOOTSTRAP}")


def get_consumer_lag(group: str) -> dict:
    """Return lag for EVERY topic and partition this consumer group has committed offsets on."""
    print(f"    [lag] 1. start: group={group}")

    # Admin client: asks the broker about the group (read-only)
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    print("    [lag] 2. admin client created")

    # Ask for all committed offsets of the group, across all topics
    request = [ConsumerGroupTopicPartitions(group)]
    print(f"    [lag] 3. request built for group {group}")

    futures = admin.list_consumer_group_offsets(request)
    print(f"    [lag] 4. request sent; waiting for broker reply")

    reply = futures[group].result(timeout=10)
    print(f"    [lag] 5. broker replied")

    committed = reply.topic_partitions
    print(f"    [lag] 6. group has offsets on {len(committed)} partition(s)")

    # Plain consumer, only to read the newest offset; throwaway group id so the real group is untouched
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "lag-checker-readonly",
        "enable.auto.commit": False,
    })
    print("    [lag] 7. watermark reader created")

    try:
        topics = {}                                     # topic -> {partition: lag}
        print("    [lag] 8. looping over partitions")

        for tp in committed:
            print(f"    [lag]    - {tp.topic}[{tp.partition}]: committed offset = {tp.offset}")

            low, high = consumer.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=5)
            print(f"    [lag]      oldest offset (low) = {low}, newest offset (high) = {high}")

            position = tp.offset if tp.offset >= 0 else low      # no commit yet: start of the log
            print(f"    [lag]      position used = {position}")

            lag = high - position
            print(f"    [lag]      lag = {high} - {position} = {lag}")

            topics.setdefault(tp.topic, {})[str(tp.partition)] = lag
            print(f"    [lag]      stored under topic {tp.topic}")

        grand_total = sum(sum(p.values()) for p in topics.values())
        print(f"    [lag] 9. grand total lag = {grand_total}")

        per_topic = {t: {"total_lag": sum(p.values()), "partitions": p} for t, p in topics.items()}
        print(f"    [lag] 10. per-topic totals = { {t: v['total_lag'] for t, v in per_topic.items()} }")

        result = {"group": group, "total_lag": grand_total, "topics": per_topic}
        print(f"    [lag] 11. returning result")
        return result

    finally:
        consumer.close()                                # always release the connection
        print("    [lag] 12. watermark reader closed")



TOOLS = [{
    "name": "get_consumer_lag",
    "description": "Get the current Kafka consumer lag for a consumer group, total and per partition.",
    "input_schema": {
        "type": "object",
        "properties": {"group": {"type": "string", "description": "Consumer group id"}},
        "required": ["group"],
    },
}]

REGISTRY = {"get_consumer_lag": get_consumer_lag}   # allow-list: name -> function

def call_model(client, model, messages):
    """Send the full history plus the tools; return the model's response."""
    print(f"[call] sending {len(messages)} message(s) as well as {messages}" )
    response = client.messages.create(
        model=model, max_tokens=1000, tools=TOOLS, messages=messages,
    )
    print(f"[call] stop_reason = {response.stop_reason}")
    print(f"[call] tokens: in={response.usage.input_tokens}, out={response.usage.output_tokens}")
    print(f"[call] blocks: {[b.type for b in response.content]}")
    return response


def run_tools(response):
    """Run each tool the model asked for. Never crash: failures go back as is_error results."""
    results = []
    print(f"[tools] 1. checking {len(response.content)} block(s) for tool requests")

    for block in response.content:
        print(f"[tools] 2. block type = {block.type}")

        if block.type != "tool_use":                         # skip thinking and text
            print("[tools]    not a tool request, skipping")
            continue

        print(f"[tools] 3. model asked for {block.name} with {block.input}")

        if block.name not in REGISTRY:                       # allow-list check
            output = {"error": f"unknown tool {block.name}"}
            is_error = True
            print(f"[tools] 4. BLOCKED: {block.name} is not in the registry")
        else:
            try:
                print(f"[tools] 4. running {block.name}")
                output = REGISTRY[block.name](**block.input)   # OUR code runs the function
                is_error = False
                print(f"[tools] 5. {block.name} succeeded")
            except Exception as exc:                          # Kafka down, timeout, bad input...
                detail = str(exc) or "no detail"
                print(f"[tools] 5a. raw error: {type(exc).__name__}: {detail}")

                if isinstance(exc, TimeoutError):             # timeouts carry no message: explain it
                    detail = f"Could not reach Kafka at {KAFKA_BOOTSTRAP} within 10s; the broker may be down."
                    print("[tools] 5b. timeout translated into a clear message")

                output = {"error": type(exc).__name__, "detail": detail}
                is_error = True
                print(f"[tools] 5c. {block.name} FAILED: {detail}")

        results.append({
            "type": "tool_result",
            "tool_use_id": block.id,                          # one result per request, always
            "content": json.dumps(output),
            "is_error": is_error,                             # model treats it as a failure, not data
        })
        print(f"[tools] 6. result added for {block.id} (is_error={is_error})")

    print(f"[tools] 7. built {len(results)} result(s)")
    return results



def main():
    """The agent loop: call the model, run tools, repeat until a final answer."""
    client, model = setup()
    messages = [{"role": "user", "content": "Is the orders-consumer group lagging? Which partition is worst?"}]

    for step in range(5):                                    # hard cap: no runaway loops
        print(f"\n===== STEP {step} =====")
        response = call_model(client, model, messages)

        if response.stop_reason != "tool_use":               # final answer
            for block in response.content:
                if block.type == "text":                     # skip thinking blocks
                    print(f"[answer] {block.text}")
            return

        messages.append({"role": "assistant", "content": response.content})  # keep it whole, thinking included
        messages.append({"role": "user", "content": run_tools(response)})    # send the results back

    print("[stop] hit the step limit without a final answer")


if __name__ == "__main__":
    main()




"""

if response.stop_reason == "tool_use":      # model wants a tool: run it and loop again
    ...
elif response.stop_reason == "end_turn":    # finished: print the answer
    ...
elif response.stop_reason == "max_tokens":  # cut off mid-reply: raise max_tokens or warn
    ...
else:                                       # stop_sequence, refusal, etc.: log and stop safely
    ...
--------

Message(
    id="msg_011ChTz...",        # unique id for this reply, useful in logs and support tickets
    type="message",
    role="assistant",           # always the model's side
    model="claude-haiku-5-5",   # which model actually answered
    content=[...],              # LIST of blocks: thinking, text, tool_use
    stop_reason="tool_use",     # WHY it stopped: tool_use, end_turn, max_tokens
    stop_sequence=None,         # only set if you used custom stop words
    usage=Usage(...),           # token counts, which is your cost
)

"""
