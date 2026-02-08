# DVC + Prefect Boilerplate

A boilerplate project demonstrating how to extend DVC pipelines with Prefect for granular task-level caching, retrying, and distributed execution.

## Overview

This project showcases a pattern where **DVC orchestrates the high-level pipeline stages**, while **Prefect handles individual task execution** within those stages. This combination gives you the best of both worlds: DVC's experiment tracking and reproducibility at the pipeline level, with Prefect's sophisticated caching, retry logic, and distributed execution at the task level.

## DVC Pipeline

The pipeline consists of two stages:

1. **`inference`**: Processes lines from an input file using a simulated LLM
2. **`judge`**: Evaluates the inference outputs using a simulated judge model

Each DVC stage is a Python script that internally uses Prefect flows and tasks. DVC tracks dependencies, parameters, and outputs at the stage level, while Prefect manages individual item processing within each stage.

## Where Prefect Fits In

While DVC stages appear as simple commands in `dvc.yaml`, each stage internally:

- Wraps its main logic in a **Prefect Flow** (`@flow` decorator)
- Processes individual items as **Prefect Tasks** (`@task` decorator via `llm_inference_task`)
- Submits tasks asynchronously and waits for completion

This architecture means:
- DVC sees: "Run inference on this file with these parameters"
- Prefect sees: "Execute 1000 individual LLM calls, each with its own retry logic and cache"

The integration happens seamlessly—you run `dvc repro` as usual, but underneath, Prefect is orchestrating the fine-grained execution.

## Why Prefect for Granular Caching?

### The Problem with Stage-Level Caching

DVC caches entire stage outputs. If you're processing 10,000 items and 9,999 succeed but 1 fails, re-running the stage means reprocessing all 10,000 items. For expensive operations like LLM inference, this is wasteful.

### Prefect's Solution

By decorating individual inference calls with `@llm_inference_task`, we get:

1. **Granular Caching**: Each LLM call is cached individually based on inputs and function source code
   - Only uncached items are processed on re-runs
   - Cache hits are instant (retrieved from S3)
   - Changes to model config automatically invalidate relevant caches

2. **Automatic Retrying**: Transient failures (API rate limits, network issues) are retried with exponential backoff
   - Configurable retry count and backoff strategy
   - Failed items don't block successful ones

3. **Distributed Execution**: Multiple machines can work on the same dataset simultaneously
   - Redis-based distributed locking prevents duplicate work
   - S3 serves as shared cache storage
   - Concurrency limits prevent overwhelming APIs

4. **DVC Compatibility**: This all happens transparently within DVC stages
   - DVC still tracks stage-level dependencies and outputs
   - No changes needed to DVC workflows
   - You get item-level benefits while keeping pipeline-level reproducibility

### Example Scenario

Imagine processing 1,000 prompts:
- First run: All 1,000 are processed, 950 succeed, 50 fail
- Prefect automatically retries the 50 failures, 45 succeed on retry
- Second run (after fixing code): Only the 5 remaining failures are attempted—945 are cache hits from S3
- With DVC alone: You'd reprocess all 1,000 items every time

## Why Both S3 and Redis?

The architecture uses two distributed backends, each serving a distinct purpose:

### S3 (via `result_storage`)
- **Purpose**: Persistent cache storage for task results
- **Why**: Durable, scalable, shared across all workers
- **What it stores**: Serialized task outputs (inference results)
- **Access pattern**: Write once per task, read on cache hits

### Redis (via `lock_manager`)
- **Purpose**: Distributed locking for cache coordination
- **Why**: Prevents race conditions when multiple workers check/write the same cache key simultaneously
- **What it stores**: Temporary locks (TTL-based)
- **Access pattern**: Acquire lock → check cache → compute if needed → release lock

Without Redis locks, two workers might simultaneously decide a result isn't cached and both compute it. With Redis, the second worker waits for the first to finish, then retrieves the now-cached result.

## Project Setup

### Prerequisites
- Python 3.12+
- Access to S3-compatible storage
- Access to Redis server (or Redis Cloud)

### Installation

1. **Clone the repository**
   ```bash
   git clone <your-repo-url>
   cd dvc-prefect-boilerplate
   ```

2. **Install dependencies**
   ```bash
   # Using uv (recommended)
   uv sync
   
   # Or using pip
   pip install -e .
   ```

3. **Configure environment variables**
   
   Create a `.env` file in the project root:
   ```env
   # Simulated API key (can be any string for this demo)
   API_KEY=your-api-key
   
   # S3 Configuration
   S3_ACCESS_KEY_ID=your-s3-access-key
   S3_SECRET_ACCESS_KEY=your-s3-secret-key
   S3_REGION=region
   S3_BUCKET_NAME=your-bucket-name
   S3_BUCKET_FOLDER=folder-inside-the-bucket
   
   # Redis Configuration
   REDIS_HOST=your-redis-host
   REDIS_PORT=redis-port
   REDIS_USERNAME=username
   REDIS_PASSWORD=your-redis-password
   ```

4. **Initialize Prefect blocks**
   ```bash
   python -m src.prefect_blocks.s3_bucket
   ```
   
   This creates a Prefect S3 bucket block for result storage.

5. **Initialize DVC** (if needed)
   ```bash
   dvc pull  # If using remote DVC storage
   ```

### Running the Pipeline

Execute the entire pipeline:
```bash
dvc repro
```

Or run individual stages:
```bash
dvc repro inference
dvc repro judge
```

## Prefect Usage Overview

### Task Decorator Pattern

The core pattern is the `llm_inference_task` decorator in `src/task_decorators/llm_inference_task.py`:

```python
@llm_inference_task
def simulate_llm_inference(input_text: str, model_config: RemoteLLMConfig, api_key: str) -> str:
    # Your LLM call here
    ...
```

This decorator automatically adds:
- **Caching**: Based on inputs (excluding `api_key`) and function source
- **Retries**: 3 attempts with exponential backoff (2, 4, 8 seconds)
- **Persistence**: Results stored in S3
- **Locking**: Redis-based distributed locks
- **Concurrency**: Limited to 10 concurrent tasks via tags

### Flow Pattern

Each DVC stage contains a Prefect flow:

```python
@flow(name="LLM Inference Flow")
def run_inference(input_path: str, output_path: str, config: RemoteLLMConfig):
    lines = read_input(input_path)
    
    # Submit tasks asynchronously
    tasks = [simulate_llm_inference.submit(line, config, API_KEY) for line in lines]
    
    # Wait for completion
    wait(tasks)
    
    # Collect results
    write_output(output_path, [task.result() for task in tasks])
```

### Cache Policy

The cache key includes:
- Function source code (`TASK_SOURCE`)
- All input parameters except `api_key` (`INPUTS - "api_key"`)

This means:
- Changing the function implementation invalidates all caches
- Changing model config invalidates relevant caches
- The API key is never stored in cache metadata

### Customization

Adjust these parameters in `llm_inference_task` decorator:
- `retries`: Number of retry attempts
- `retry_delay_seconds`: Backoff strategy
- `concurrency_limit`: Max parallel tasks (set via `set_concurrency_limit()`)
- Cache policy: Modify `TASK_CACHE_POLICY` to change what invalidates caches

## Project Structure

```
├── dvc.yaml                    # DVC pipeline definition
├── params.yaml                 # Pipeline parameters (tracked by DVC)
├── data/
│   └── input.txt              # Input data
├── src/
│   ├── stages/
│   │   ├── inference.py       # Inference stage (Prefect flow)
│   │   └── judge.py           # Judge stage (Prefect flow)
│   ├── task_decorators/
│   │   └── llm_inference_task.py  # Reusable task decorator
│   ├── simulate_llm_inference.py  # Simulated LLM task
│   └── simulate_judge_inference.py  # Simulated judge task
└── out/
    ├── output.txt             # Inference results
    └── judge_output.txt       # Judge results
```

## Key Takeaways

1. **DVC for pipeline orchestration**: Track experiments, parameters, and data dependencies
2. **Prefect for task execution**: Get granular caching, retries, and distributed processing
3. **Seamless integration**: Works with existing DVC workflows—just run `dvc repro`
4. **Cost savings**: Avoid reprocessing expensive LLM calls on pipeline re-runs
5. **Resilience**: Automatic retries handle transient failures gracefully
6. **Scalability**: Add workers to parallelize processing across machines