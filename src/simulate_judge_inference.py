import random
import time

from src.schemas.RemoteLLMConfig import RemoteLLMConfig
from src.task_decorators.llm_inference_task import llm_inference_task


@llm_inference_task
def simulate_judge_inference(
    input_text: str, model_config: RemoteLLMConfig, api_key: str
) -> str:
    """
    Simulates judge inference by randomly returning "good" or "bad" based on the input text.
    """

    # Simulate some processing time
    time.sleep(0.05)

    if random.random() < 0.5:
        return f"good | {input_text}"
    else:
        return f"bad | {input_text}"
