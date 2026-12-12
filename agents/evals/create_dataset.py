from dotenv import load_dotenv
from langsmith import Client

load_dotenv()                                            # reads LANGSMITH_API_KEY
client = Client()
print("[dataset] connected to LangSmith")

dataset = client.create_dataset(
    dataset_name="kafka-incidents",
    description="Known-truth Kafka incidents for evaluating the incident graph",
)
print(f"[dataset] created: {dataset.name}")

# Each example: the alert the agent receives, and what a correct diagnosis must say.
# 'setup' says how to put the cluster in that state before the run.
inputs = [
    {"alert": "ConsumerLagHigh on orders-consumer", "setup": "healthy: consumer running, traffic caught up"},
    {"alert": "ConsumerLagHigh on orders-consumer", "setup": "fresh cluster: no messages produced yet"},
    {"alert": "ConsumerLagHigh on orders-consumer", "setup": "consumer stopped, 5000 orders sent"},
]
outputs = [
    {"verdict": "healthy",     "must_mention": ["STABLE"]},
    {"verdict": "no data yet", "must_mention": ["no committed offsets"]},
    {"verdict": "backlog",     "must_mention": ["EMPTY"]},
]

client.create_examples(inputs=inputs, outputs=outputs, dataset_id=dataset.id)
print(f"[dataset] added {len(inputs)} example(s)")
