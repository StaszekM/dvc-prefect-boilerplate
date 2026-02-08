import random
import time
from datetime import datetime

from dotenv import load_dotenv

from src.schemas.RemoteLLMConfig import RemoteLLMConfig
from src.task_decorators.llm_inference_task import llm_inference_task

load_dotenv()

SLEEP_TIME_SECONDS = 0.1
FAILURE_PROBABILITY = 0.5


@llm_inference_task
def simulate_llm_inference(
    input_text: str, model_config: RemoteLLMConfig, api_key: str
) -> str:
    """
    Simulate an LLM inference call.

    Sleeps for a short duration to emulate inference latency, then returns a string
    combining the current datetime, the input text, and simple model metadata.

    The function may randomly raise ValueError to demonstrate retry behavior in the
    task decorator.

    Args:
        input_text (str): Text to be "processed" by the simulated model.
        model_config (RemoteLLMConfig): Model configuration (e.g., model_name, temperature).

    Returns:
        str: A formatted string "<DD-MM-YYYY, HH:MM:SS>: <input_text> | Model: <name>, Temp: <temp>".

    Raises:
        ValueError: If a simulated failure occurs (based on FAILURE_PROBABILITY).

    Side effects:
        Sleeps for SLEEP_TIME seconds and reads current system time.
    """
    time.sleep(SLEEP_TIME_SECONDS)

    assert api_key, "API key must be provided for inference"

    if random.random() < FAILURE_PROBABILITY:
        raise ValueError("Simulated inference failure")

    current_time = datetime.now()
    formatted_datetime = current_time.strftime("%d-%m-%Y, %H:%M:%S")
    model_metadata = (
        f"Model: {model_config.model_name}, Temp: {model_config.temperature}"
    )

    return f"{formatted_datetime}: {input_text} | {model_metadata}"
