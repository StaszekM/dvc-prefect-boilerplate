import os
import random
import time
from datetime import datetime

from dotenv import load_dotenv
from prefect import task
from prefect.cache_policies import INPUTS, TASK_SOURCE
from prefect.tasks import exponential_backoff
from prefect.transactions import IsolationLevel
from prefect_aws.s3 import S3Bucket
from prefect_redis import RedisLockManager  # pyright: ignore[reportMissingTypeStubs]

from src.prefect_blocks.s3_bucket import BUCKET_BLOCK_NAME
from src.schemas.RemoteLLMConfig import RemoteLLMConfig

load_dotenv()

SLEEP_TIME_SECONDS = 0.1
FAILURE_PROBABILITY = 0.5

TASK_CACHE_POLICY = (
    INPUTS - "api_key"
) + TASK_SOURCE  # Cache based on function source code (including the decorator) and inputs (except 'api_key', we do not want anyone to see our API key in the shared cache)

REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])
REDIS_USERNAME = os.environ["REDIS_USERNAME"]
REDIS_PASSWORD = os.environ["REDIS_PASSWORD"]


@task(
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=2),  # 2, 4, 8... seconds
    cache_policy=TASK_CACHE_POLICY.configure(
        isolation_level=IsolationLevel.SERIALIZABLE,
        lock_manager=RedisLockManager(
            host=REDIS_HOST,
            port=REDIS_PORT,
            username=REDIS_USERNAME,
            password=REDIS_PASSWORD,
        ),
    ),
    persist_result=True,  # Cache_policy arg should be enough to enable persistence, but let's be explicit
    result_storage=S3Bucket.load(BUCKET_BLOCK_NAME),  # type: ignore (coroutine resolves to object)
    tags=["llm_inference"],  # targeted by concurrency limits
)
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
