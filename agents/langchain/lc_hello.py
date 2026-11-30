import os
from dotenv import load_dotenv
from langchain.chat_models import init_chat_model   # one function for every provider

load_dotenv()
print("[setup] .env loaded")

model_id = os.environ["ANTHROPIC_MODEL"]
print(f"[setup] model id = {model_id}")

llm = init_chat_model(model_id, model_provider="anthropic")   # switch provider by changing this
print("[setup] chat model created")

reply = llm.invoke("In one sentence, what is Kafka consumer lag?")
print(f"[reply] type = {type(reply).__name__}")              # an AIMessage, not Anthropic's Message
print(f"[reply] text = {reply.content}")
print(f"[reply] usage = {reply.usage_metadata}")             # tokens, in LangChain's common format
