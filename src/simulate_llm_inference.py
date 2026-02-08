import random
import time
from datetime import datetime

from prefect import task
from prefect.tasks import exponential_backoff

SLEEP_TIME = 0.1  # Simulated inference time in seconds
FAILURE_PROBABILITY = 0.5


@task(
    retries=3, retry_delay_seconds=exponential_backoff(backoff_factor=2)
)  # 2, 4, 8... seconds
def simulate_llm_inference(input_text: str) -> str:
    """
    Simulate LLM inference by waiting and appending current datetime.

    Args:
        input_text: The input text to process

    Returns:
        Inference result as input text + formatted datetime
    """
    # Simulate inference time
    time.sleep(SLEEP_TIME)

    if random.random() < FAILURE_PROBABILITY:
        raise ValueError("Simulated inference failure")

    # Get current datetime and format it
    current_time = datetime.now()
    formatted_datetime = current_time.strftime("%d-%m-%Y, %H:%M:%S")

    # Return input + datetime
    return f"{formatted_datetime}: {input_text}"
