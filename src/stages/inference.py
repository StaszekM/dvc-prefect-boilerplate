#!/usr/bin/env python3
"""
Inference script that simulates LLM inference on a text dataset.
"""
import argparse
import asyncio
import os
from pathlib import Path
from typing import List

import dvc.api  # type: ignore
from dotenv import load_dotenv
from prefect import flow, get_client
from prefect.futures import PrefectFuture, wait
from tqdm import tqdm

from src.schemas.RemoteLLMConfig import RemoteLLMConfig
from src.simulate_llm_inference import simulate_llm_inference

load_dotenv()

API_KEY = os.environ["API_KEY"]

USE_TQDM = False  # Set to False to disable progress bars


async def set_concurrency_limit():
    async with get_client() as client:
        await client.create_concurrency_limit(tag="llm_inference", concurrency_limit=10)


asyncio.run(set_concurrency_limit())


@flow(
    name="LLM Inference Flow", description="Run simulated LLM inference on a text file."
)
def run_inference(input_path: str, output_path: str, config: RemoteLLMConfig):
    """
    Run inference on all lines in the input file.

    Args:
        input_path: Path to input text file
        output_path: Path to output file
    """
    input_file = Path(input_path)
    output_file = Path(output_path)

    # Ensure output directory exists
    output_file.parent.mkdir(parents=True, exist_ok=True)

    # Read input file
    with open(input_file, "r", encoding="utf-8") as f:
        lines = f.readlines()

    if USE_TQDM:
        iterator = tqdm(lines, desc="Processing", unit="line", total=len(lines))
    else:
        iterator = lines

    tasks: List[PrefectFuture[str]] = []

    for line in iterator:
        line = line.strip()
        if not line:  # Skip empty lines
            continue

        task: PrefectFuture[str] = (simulate_llm_inference).submit(line, config, API_KEY)  # type: ignore (submit is added by the task decorator)
        tasks.append(task)

    wait(tasks)  # Wait for all tasks to complete

    # Write results
    with open(output_file, "w", encoding="utf-8") as f:
        f.write("\n".join([task.result() for task in tasks]))

    print(f"\nInference complete! Processed {len(tasks)} lines.")
    print(f"Output saved to: {output_path}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Run simulated LLM inference on a text file."
    )
    parser.add_argument("input_path", help="Path to input text file")
    parser.add_argument("output_path", help="Path to write outputs")
    args = parser.parse_args()

    model_config = RemoteLLMConfig.model_validate(
        dvc.api.params_show()  # pyright: ignore[reportUnknownMemberType]
    )

    run_inference(args.input_path, args.output_path, config=model_config)
