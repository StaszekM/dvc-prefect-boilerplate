#!/usr/bin/env python3
"""
Inference script that simulates LLM inference on a text dataset.
"""
import argparse
from pathlib import Path
from typing import List

from src.simulate_llm_inference import simulate_llm_inference
from tqdm import tqdm


def run_inference(input_path: str, output_path: str):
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
        # Process each line with a progress bar
        results: List[str] = []
        for line in tqdm(lines, desc="Processing", unit="line", total=len(lines)):
            line = line.strip()
            if line:  # Skip empty lines
                result = simulate_llm_inference(line)
                results.append(result)
                tqdm.write(f"Processed: {line[:50]}...")

        # Write results
        with open(output_file, "w", encoding="utf-8") as f:
            f.write("\n".join(results))

        print(f"\nInference complete! Processed {len(results)} lines.")
        print(f"Output saved to: {output_path}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Run simulated LLM inference on a text file."
    )
    parser.add_argument("input_path", help="Path to input text file")
    parser.add_argument("output_path", help="Path to write outputs")
    args = parser.parse_args()

    run_inference(args.input_path, args.output_path)
