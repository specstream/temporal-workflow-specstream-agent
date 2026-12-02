"""Runs the worker: python worker.py (TEMPORAL_ADDRESS defaults to localhost:7233)."""

import asyncio
import concurrent.futures
import os

from temporalio.client import Client
from temporalio.worker import Worker

from activities import read_pages, search
from workflows import ResearchWorkflow

TASK_QUEUE = "specstream-research"


async def main() -> None:
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"),
                                  namespace=os.environ.get("TEMPORAL_NAMESPACE", "default"))
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        worker = Worker(client, task_queue=TASK_QUEUE, workflows=[ResearchWorkflow],
                        activities=[search, read_pages], activity_executor=pool)
        print(f"worker on {TASK_QUEUE}")
        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
