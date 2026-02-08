import time
from datetime import datetime

SLEEP_TIME = 0.1  # Simulated inference time in seconds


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

    # Get current datetime and format it
    current_time = datetime.now()
    formatted_datetime = current_time.strftime("%d-%m-%Y, %H:%M:%S")

    # Return input + datetime
    return f"{formatted_datetime}: {input_text}"
