import os
import sys
import uuid
import asyncio
from dotenv import load_dotenv
from langsmith import Client, aevaluate
from langchain_core.messages import SystemMessage

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "langgraph"))
from incident_graph_live import build_graph, SYSTEM_PROMPT     # reuse the real graph and prompt
from evaluators import mentions_required

GRAPH = None                                                  # built once, reused for every example


async def target(inputs: dict) -> dict:
    """What LangSmith calls for each example: run the graph on the alert, return the diagnosis."""
    global GRAPH
    if GRAPH is None:
        GRAPH = await build_graph()
        print("[target] graph built")

    print(f"[target] alert = {inputs['alert']}  (setup: {inputs['setup']})")
    start = {"alert": inputs["alert"],
             "messages": [SystemMessage(SYSTEM_PROMPT), ("user", f"Alert: {inputs['alert']}. Investigate the cause.")],
             "diagnosis": ""}
    config = {"configurable": {"thread_id": str(uuid.uuid4())},   # fresh thread every run
              "recursion_limit": 15}

    final = await GRAPH.ainvoke(start, config=config)
    print(f"[target] diagnosis: {final['diagnosis'][:100]}")
    return {"diagnosis": final["diagnosis"]}


async def main(setup_keyword: str):
    load_dotenv()
    client = Client()

    examples = [ex for ex in client.list_examples(dataset_name="kafka-incidents")
                if setup_keyword in ex.inputs["setup"]]                # only the scenario we set up
    print(f"[eval] running {len(examples)} example(s) matching '{setup_keyword}'")

    results = await aevaluate(
        target,
        data=examples,
        evaluators=[mentions_required],
        experiment_prefix=f"b6-{setup_keyword.replace(' ', '-')}",
        num_repetitions=3,                                             # run 3 times: models vary
    )
    print("[eval] done; open LangSmith > Datasets & Experiments > kafka-incidents")


if __name__ == "__main__":
    asyncio.run(main("consumer stopped"))
