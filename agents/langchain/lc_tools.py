from langchain_core.tools import tool
import os
from dotenv import load_dotenv
from langchain.chat_models import init_chat_model
from langgraph.prebuilt import create_react_agent   # decorator that turns a function into a LangChain tool
from langchain.agents import create_agent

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


def build_agent():
    """Create the model and wrap it with our tool in a ready-made agent loop."""
    load_dotenv()
    print("[agent] .env loaded")

    llm = init_chat_model(os.environ["ANTHROPIC_MODEL"], model_provider="anthropic")
    print("[agent] model created")

    #agent = create_react_agent(llm, tools=[get_consumer_lag])  #deprecated # schema, registry and loop handled for us
    agent = create_agent(llm, tools=[get_consumer_lag])
    print("[agent] agent built with 1 tool")
    return agent


if __name__ == "__main__":
    agent = build_agent()

    question = {"messages": [("user", "Is the orders-consumer group lagging? Which partition is worst?")]}
    print("[run] sending question")

    result = agent.invoke(question)                              # runs the whole loop
    print(f"[run] finished with {len(result['messages'])} messages {result['messages'][-1].content} in history")

    for msg in result["messages"]:
        print(f"[history] {type(msg).__name__}: {msg.text[:120]}")   # text only, thinking skipped

    print(f"[answer] {result['messages'][-1].text}")                # the final answer, clean

                         # full built-in documentation for the class
