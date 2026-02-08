import asyncio
import os
from typing import Callable, ParamSpec, TypeVar

import prefect
from prefect import get_client, task
from prefect.cache_policies import INPUTS, TASK_SOURCE
from prefect.tasks import exponential_backoff
from prefect.transactions import IsolationLevel
from prefect_aws.s3 import S3Bucket
from prefect_redis import RedisLockManager  # type: ignore

from src.prefect_blocks.s3_bucket import BUCKET_BLOCK_NAME

TASK_CACHE_POLICY = (
    INPUTS - "api_key"
) + TASK_SOURCE  # Cache based on function source code (including the decorator) and inputs (except 'api_key', we do not want anyone to see our API key in the shared cache)
REDIS_HOST = os.environ["REDIS_HOST"]
REDIS_PORT = int(os.environ["REDIS_PORT"])
REDIS_USERNAME = os.environ["REDIS_USERNAME"]
REDIS_PASSWORD = os.environ["REDIS_PASSWORD"]

R = TypeVar("R")
P = ParamSpec("P")


async def set_concurrency_limit():
    async with get_client() as client:
        await client.create_concurrency_limit(tag="llm_inference", concurrency_limit=10)


asyncio.run(set_concurrency_limit())


def llm_inference_task(_func: Callable[P, R]) -> prefect.Task[P, R]:
    return task(
        __fn=_func,
        retries=3,
        retry_delay_seconds=exponential_backoff(backoff_factor=2),  # 2, 4, 8... seconds
        cache_policy=TASK_CACHE_POLICY.configure(
            isolation_level=IsolationLevel.SERIALIZABLE,
            lock_manager=RedisLockManager(  # for proper locking when multiple machines run the same task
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
