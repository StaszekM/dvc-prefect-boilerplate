#!/usr/bin/env python3
"""
Judge script that evaluates inference outputs.
"""
import argparse
import os
from pathlib import Path
from typing import Any, List

import dvc.api  # type: ignore
import tqdm
from dotenv import load_dotenv
from prefect import flow
from prefect.futures import PrefectFuture, wait

from src.schemas.RemoteLLMConfig import RemoteLLMConfig
from src.simulate_judge_inference import simulate_judge_inference

load_dotenv()

API_KEY = os.environ["API_KEY"]


@flow(
    name="Judge Flow",
    description="Run simulated judge evaluation on inference outputs.",
)
def run_judge(input_path: str, output_path: str, config: RemoteLLMConfig):
    """
    Run judge evaluation on all lines in the input file.

    Args:
        input_path: Path to input text file (output from inference stage)
        output_path: Path to output file
    """
    input_file = Path(input_path)
    output_file = Path(output_path)

    # Ensure output directory exists
    output_file.parent.mkdir(parents=True, exist_ok=True)

    # Read input file
    with open(input_file, "r", encoding="utf-8") as f:
        lines = f.readlines()

    tasks: List[PrefectFuture[str]] = []

    progress_bar = tqdm.tqdm(total=len(lines), desc="Processing")

    def update_progress_bar(_: Any):
        progress_bar.update(1)

    for line in lines:
        line = line.strip()
        if not line:  # Skip empty lines
            continue

        task = simulate_judge_inference.submit(
            line,
            config,
            API_KEY,
        )
        task.add_done_callback(update_progress_bar)
        tasks.append(task)

    wait(tasks)  # Wait for all tasks to complete

    # Write results
    with open(output_file, "w", encoding="utf-8") as f:
        f.write("\n".join([task.result() for task in tasks]))

    print(f"\nJudge evaluation complete! Processed {len(tasks)} lines.")
    print(f"Output saved to: {output_path}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Run simulated judge evaluation on inference outputs."
    )
    parser.add_argument("input_path", help="Path to input text file")
    parser.add_argument("output_path", help="Path to write outputs")
    args = parser.parse_args()

    model_config = RemoteLLMConfig.model_validate(
        dvc.api.params_show()  # pyright: ignore[reportUnknownMemberType]
    )

    run_judge(args.input_path, args.output_path, config=model_config)
