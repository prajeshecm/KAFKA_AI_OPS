import sys
import os
#from mcp.server.fastmcp import FastMCP     # high-level server: tools from plain functions

from confluent_kafka import Consumer, TopicPartition, ConsumerGroupTopicPartitions
from confluent_kafka.admin import AdminClient

#KAFKA_BOOTSTRAP = "localhost:9092"     # EXTERNAL listener: this script runs on your Mac, outside Docker
#print(f"[config] KAFKA_BOOTSTRAP = {KAFKA_BOOTSTRAP}")

# Kafka address from the environment: localhost:9092 on the Mac, kafka:29092 inside Docker
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
print(f"[config] KAFKA_BOOTSTRAP = {KAFKA_BOOTSTRAP}")

def log(msg: str) -> None:
    """Print to stderr so we never corrupt the stdio protocol on stdout."""
    print(msg, file=sys.stderr, flush=True)

try:
    from mcp.server.mcpserver import MCPServer as Server   # mcp 2.x name
    log_version = "2.x (MCPServer)"
except ModuleNotFoundError:
    from mcp.server.fastmcp import FastMCP as Server       # mcp 1.x name, pulled in by the adapter
    log_version = "1.x (FastMCP)"

mcp = Server("kafka")
log(f"[server] created with mcp {log_version}")


@mcp.tool()
def get_consumer_lag(group: str) -> dict:
    """Get Kafka consumer lag for a consumer group across every topic it consumes, total and per partition.

    Args:
        group: Consumer group id, for example orders-consumer.
    """
     # Admin client: asks the broker about the group (read-only)
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    log("    [lag] 2. admin client created")

    # Ask for all committed offsets of the group, across all topics
    request = [ConsumerGroupTopicPartitions(group)]
    log(f"    [lag] 3. request built for group {group}")

    futures = admin.list_consumer_group_offsets(request)
    log(f"    [lag] 4. request sent; waiting for broker reply")

    reply = futures[group].result(timeout=10)
    log(f"    [lag] 5. broker replied")

    committed = reply.topic_partitions
    log(f"    [lag] 6. group has offsets on {len(committed)} partition(s)")

    # Plain consumer, only to read the newest offset; throwaway group id so the real group is untouched
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "lag-checker-readonly",
        "enable.auto.commit": False,
    })
    log("    [lag] 7. watermark reader created")

    try:
        topics = {}                                     # topic -> {partition: lag}
        log("    [lag] 8. looping over partitions")

        for tp in committed:
            log(f"    [lag]    - {tp.topic}[{tp.partition}]: committed offset = {tp.offset}")

            low, high = consumer.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=5)
            log(f"    [lag]      oldest offset (low) = {low}, newest offset (high) = {high}")

            position = tp.offset if tp.offset >= 0 else low      # no commit yet: start of the log
            log(f"    [lag]      position used = {position}")

            lag = high - position
            log(f"    [lag]      lag = {high} - {position} = {lag}")

            topics.setdefault(tp.topic, {})[str(tp.partition)] = lag
            log(f"    [lag]      stored under topic {tp.topic}")

        grand_total = sum(sum(p.values()) for p in topics.values())
        log(f"    [lag] 9. grand total lag = {grand_total}")

        per_topic = {t: {"total_lag": sum(p.values()), "partitions": p} for t, p in topics.items()}
        log(f"    [lag] 10. per-topic totals = { {t: v['total_lag'] for t, v in per_topic.items()} }")

        result = {"group": group, "total_lag": grand_total, "topics": per_topic}
        log(f"    [lag] 11. returning result")
        return result

    finally:
        consumer.close()                                # always release the connection
        log("    [lag] 12. watermark reader closed")


if __name__ == "__main__":
    transport = os.getenv("MCP_TRANSPORT", "stdio")        # stdio by default, http when asked
    log(f"[server] transport = {transport}")

    if transport == "http":
        mcp.settings.host = os.getenv("MCP_HOST", "127.0.0.1")   # 0.0.0.0 inside Docker
        mcp.settings.port = int(os.getenv("MCP_PORT", "8000"))
        log(f"[server] listening on http://{mcp.settings.host}:{mcp.settings.port}/mcp")
        mcp.run(transport="streamable-http")              # a web server; the endpoint path is /mcp
    else:
        log("[server] waiting for a client on stdin/stdout")
        mcp.run(transport="stdio")         # waits for a client on stdin/stdout
