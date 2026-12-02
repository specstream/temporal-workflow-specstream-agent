// Runs researchWorkflow on Temporal's test server against the local stand-in API.
// The test server is downloaded on the first run; set TEMPORAL_TEST_SERVER_PATH to a downloaded binary to run offline.
import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { MockActivityEnvironment, TestWorkflowEnvironment } from "@temporalio/testing";
import { Runtime, DefaultLogger, Worker } from "@temporalio/worker";
import { WorkflowFailedError } from "@temporalio/client";
import * as activities from "../activities";
import { researchWorkflow, type ResearchInput } from "../workflows";
import { startMock } from "./mock";

let env: TestWorkflowEnvironment;
let mock: Awaited<ReturnType<typeof startMock>>;
let worker: Worker;
let running: Promise<void>;
let n = 0;

before(async () => {
  Runtime.install({ logger: new DefaultLogger("WARN") });
  mock = await startMock();
  process.env.SPECSTREAM_API_BASE = mock.base;
  const path = process.env.TEMPORAL_TEST_SERVER_PATH;
  env = await TestWorkflowEnvironment.createTimeSkipping(path ? { server: { executable: { type: "existing-path", path } } } : {});
  worker = await Worker.create({ connection: env.nativeConnection, taskQueue: "q", workflowsPath: require.resolve("../workflows"), activities });
  running = worker.run();
});

after(async () => {
  worker.shutdown();
  await running;
  await env.teardown();
  await mock.close();
});

beforeEach(() => {
  mock.calls.length = 0;
  process.env.SPECSTREAM_API_KEY = "test-key";
});

const run = (input: ResearchInput) => env.client.workflow.execute(researchWorkflow, { taskQueue: "q", workflowId: `t-${++n}`, args: [input] });

test("searches each angle once, then reads the best pages", async () => {
  const result = await run({ question: "ev battery recycling rules", queries: ["eu battery regulation", "eu battery regulation", "nulls angle"], maxPages: 3 });
  const searches = mock.calls.filter((c) => c.path === "/v1/web-search");
  const reads = mock.calls.filter((c) => c.path === "/v1/extract");
  assert.equal(result.searches, 2);
  assert.equal(searches.length, 2);
  assert.ok(searches.every((c) => c.body.speed === "fast"));
  assert.equal(reads.length, 1);
  assert.deepEqual(reads[0].body.urls, ["https://example.com/1", "https://example.org/a", "https://example.com/2"]);
  assert.equal(reads[0].body.query, "ev battery recycling rules");
  assert.match(String(reads[0].headers["idempotency-key"]), /^t-\d+:/);
  assert.deepEqual(result.pages.map((p) => p.status), ["ok", "ok", "ok"]);
  const nulls = result.sources.find((s) => s.url === "https://example.org/a");
  assert.deepEqual([nulls?.title, nulls?.published], ["", null]);
  assert.equal(result.costUsd, 0.0044);
});

test("no sources means no read", async () => {
  const result = await run({ question: "nothing anywhere" });
  assert.deepEqual([result.sources, result.pages, result.costUsd], [[], [], 0]);
  assert.equal(mock.calls.filter((c) => c.path === "/v1/extract").length, 0);
});

test("a busy API is waited out", async () => {
  const result = await run({ question: "busy question", maxPages: 1 });
  assert.equal(result.pages.length, 1);
});

test("a blocked page comes back with no text, priced at the pages read", async () => {
  const read = await new MockActivityEnvironment().run(activities.readPages, ["https://blocked.example/x", "https://example.com/a"]);
  assert.deepEqual(read.pages.map((p) => [p.status, p.text === ""]), [["blocked", true], ["ok", false]]);
  assert.equal(read.priceUsd, 0.0008);
});

test("a refused key fails the workflow without retries", async () => {
  process.env.SPECSTREAM_API_KEY = "bad-key";
  await assert.rejects(run({ question: "anything" }), (error: unknown) => {
    assert.ok(error instanceof WorkflowFailedError);
    assert.match(String((error.cause as Error | undefined)?.cause), /invalid_token/);
    return true;
  });
  assert.equal(mock.calls.length, 1);
});
