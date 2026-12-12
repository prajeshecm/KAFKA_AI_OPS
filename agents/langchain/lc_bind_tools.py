import os
from dotenv import load_dotenv
from langchain.chat_models import init_chat_model
from langchain_core.messages import HumanMessage
from lc_tools import get_consumer_lag          # reuse the @tool you already wrote
from langchain_core.tools import tool
from langchain_core.messages import ToolMessage

from confluent_kafka import Consumer, TopicPartition, ConsumerGroupTopicPartitions
from confluent_kafka.admin import AdminClient

KAFKA_BOOTSTRAP = "localhost:9092"     # EXTERNAL listener: this script runs on your Mac, outside Docker
print(f"[config] KAFKA_BOOTSTRAP = {KAFKA_BOOTSTRAP}")


@tool
def get_consumer_lag(group: str) -> dict:
    """Get Kafka consumer lag for a consumer group across every topic it consumes, total and per partition.

    Args:
        group: Consumer group id, for example orders-consumer.
    """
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


def build_llm_with_tools():
    """Create the model and tell it which tools exist. Nothing runs them automatically."""
    load_dotenv()
    print("[setup] .env loaded")

    llm = init_chat_model(os.environ["ANTHROPIC_MODEL"], model_provider="anthropic")
    print("[setup] model created")

    llm_with_tools = llm.bind_tools([get_consumer_lag])   # attaches the schema to every call
    print("[setup] tool bound: get_consumer_lag")
    return llm_with_tools


from langchain_core.messages import ToolMessage

REGISTRY = {"get_consumer_lag": get_consumer_lag}     # allow-list, same idea as B1


def run_tool_calls(reply):
    """Run each tool the model asked for; return one ToolMessage per call."""
    results = []
    print(f"[tools] 1. model requested {len(reply.tool_calls)} tool call(s)")

    for call in reply.tool_calls:
        print(f"[tools] 2. call: name={call['name']}, args={call['args']}, id={call['id']}")

        if call["name"] not in REGISTRY:                       # unknown tool: don't run it
            content = f"error: unknown tool {call['name']}"
            print(f"[tools] 3. BLOCKED {call['name']}")
        else:
            try:
                output = REGISTRY[call["name"]].invoke(call["args"])   # OUR code runs it
                content = str(output)
                print(f"[tools] 3. {call['name']} succeeded")
            except Exception as exc:
                content = f"error: {type(exc).__name__}: {exc}"
                print(f"[tools] 3. {call['name']} FAILED: {content}")

        results.append(ToolMessage(content=content, tool_call_id=call["id"]))   # links result to request
        print(f"[tools] 4. ToolMessage added for {call['id']}")

    return results


if __name__ == "__main__":
    llm_with_tools = build_llm_with_tools()

    messages = [HumanMessage("Is the orders-consumer group lagging? Which partition is worst?")]
    print(f"[call] sending {len(messages)} message(s)")

    """reply = llm_with_tools.invoke(messages)
    print(f"[call] reply type = {type(reply).__name__}")
    print(f"[call] tool calls requested = {reply.tool_calls}") """  # the model ASKS; nothing has run

    for step in range(5):                                      # hard cap, as in B1
        print(f"\n===== STEP {step} =====")
        reply = llm_with_tools.invoke(messages)
        print(f"[call] tool calls = {len(reply.tool_calls)}")

        messages.append(reply)                                 # keep the whole AIMessage, thinking included
        print("[history] AIMessage added")

        if not reply.tool_calls:                               # no tools requested: final answer
            print(f"[answer] {reply.text}")
            break

        messages.extend(run_tool_calls(reply))                 # send results back
        print(f"[history] now {len(messages)} messages")
