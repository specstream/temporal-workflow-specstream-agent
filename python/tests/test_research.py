"""Runs ResearchWorkflow on Temporal's test server against a local stand-in for the SpecStream API.

The test server is downloaded on the first run; set TEMPORAL_TEST_SERVER_PATH to a downloaded binary to run offline.
"""

import asyncio
import concurrent.futures
import os
import sys
import unittest
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]

from mock_specstream import Mock  # noqa: E402
from temporalio.client import WorkflowFailureError  # noqa: E402
from temporalio.testing import WorkflowEnvironment  # noqa: E402
from temporalio.worker import Worker  # noqa: E402

from activities import read_pages, search  # noqa: E402
from workflows import ResearchInput, ResearchWorkflow  # noqa: E402


async def run(request: ResearchInput):
    path = os.environ.get("TEMPORAL_TEST_SERVER_PATH")
    env = await (WorkflowEnvironment.start_time_skipping(test_server_existing_path=path) if path
                 else WorkflowEnvironment.start_time_skipping())
    async with env:
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            async with Worker(env.client, task_queue="q", workflows=[ResearchWorkflow], activities=[search, read_pages],
                              activity_executor=pool):
                return await env.client.execute_workflow(ResearchWorkflow.run, request, id=f"t-{uuid.uuid4().hex}", task_queue="q")


class ResearchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = Mock().__enter__()
        os.environ["SPECSTREAM_API_BASE"] = cls.mock.base

    @classmethod
    def tearDownClass(cls):
        cls.mock.__exit__(None, None, None)

    def setUp(self):
        self.mock.calls.clear()
        os.environ["SPECSTREAM_API_KEY"] = "test-key"

    def test_searches_angles_then_reads_pages(self):
        result = asyncio.run(run(ResearchInput("ev battery recycling rules", ["eu battery regulation", "eu battery regulation", "nulls angle"], 3)))
        searches = [c for c in self.mock.calls if c["path"] == "/v1/web-search"]
        reads = [c for c in self.mock.calls if c["path"] == "/v1/extract"]
        self.assertEqual(result.searches, 2)
        self.assertEqual(len(searches), 2)
        self.assertTrue(all(c["body"]["speed"] == "fast" for c in searches))
        self.assertEqual(len(reads), 1)
        self.assertEqual(reads[0]["body"]["urls"], ["https://example.com/1", "https://example.org/a", "https://example.com/2"])
        self.assertEqual(reads[0]["body"]["query"], "ev battery recycling rules")
        self.assertTrue(reads[0]["headers"]["Idempotency-Key"].startswith("t-"))
        self.assertEqual([p.status for p in result.pages], ["ok", "ok", "ok"])
        nulls = [s for s in result.sources if s.url == "https://example.org/a"][0]
        self.assertEqual((nulls.title, nulls.published), ("", None))
        self.assertAlmostEqual(result.cost_usd, 0.002 + 0.0024)

    def test_no_sources_reads_nothing(self):
        result = asyncio.run(run(ResearchInput("nothing anywhere")))
        self.assertEqual((result.sources, result.pages, result.cost_usd), ([], [], 0.0))
        self.assertFalse([c for c in self.mock.calls if c["path"] == "/v1/extract"])

    def test_busy_api_is_waited_out(self):
        result = asyncio.run(run(ResearchInput("busy question", max_pages=1)))
        self.assertEqual(len(result.pages), 1)

    def test_refused_key_fails_without_retries(self):
        os.environ["SPECSTREAM_API_KEY"] = "bad-key"
        with self.assertRaises(WorkflowFailureError) as caught:
            asyncio.run(run(ResearchInput("anything")))
        self.assertIn("invalid_token", str(caught.exception.cause.cause))
        self.assertEqual(len(self.mock.calls), 1, "a refused key is not retried")


if __name__ == "__main__":
    unittest.main()
