import os
from dotenv import load_dotenv          # reads .env into environment variables
from anthropic import Anthropic         # official SDK

load_dotenv()                            # loads ANTHROPIC_API_KEY and ANTHROPIC_MODEL

client = Anthropic()                     # picks up ANTHROPIC_API_KEY automatically
model = os.environ["ANTHROPIC_MODEL"]    # model id lives in .env, not in code
print(f"Using model {model} with keyyy {client.api_key[:4]}...{client.api_key[-4:]}")  # don't print the whole key

response = client.messages.create(
    model=model,
    max_tokens=200,                      # cap the reply length, which also caps cost
    messages=[{"role": "user", "content": "In one sentence, what is Kafka consumer lag?"}],
)
print(response.content[0].text)          # the model's answer
print(response.usage)                    # tokens in and out, which is what you pay for anthroic or any model.
