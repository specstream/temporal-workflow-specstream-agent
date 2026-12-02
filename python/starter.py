"""Starts one research workflow and prints its sources and pages.

    python starter.py "What changed in the EU AI Act timeline?" "EU AI Act delay 2026" "AI Act GPAI obligations date"
"""

import asyncio
import os
import sys
import uuid

from temporalio.client import Client

from workflows import ResearchInput, ResearchWorkflow
from worker import TASK_QUEUE


async def main(question: str, queries: list[str]) -> None:
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    result = await client.execute_workflow(ResearchWorkflow.run, ResearchInput(question, queries),
                                           id=f"research-{uuid.uuid4().hex[:12]}", task_queue=TASK_QUEUE)
    for page in result.pages:
        print(f"[{page.status}] {page.title or page.url}\n  {page.url}\n  {page.text[:300]!r}\n")
    print(f"{result.searches} searches, {len(result.pages)} pages read, ${result.cost_usd:.4f}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    asyncio.run(main(sys.argv[1], sys.argv[2:]))
