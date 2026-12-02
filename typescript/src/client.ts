// npm start "What changed in the EU AI Act timeline?" "EU AI Act delay 2026" "AI Act GPAI obligations date"
import { Client, Connection } from "@temporalio/client";
import { randomUUID } from "node:crypto";
import { researchWorkflow } from "./workflows";
import { TASK_QUEUE } from "./worker";

async function main() {
  const [question, ...queries] = process.argv.slice(2);
  if (!question) throw new Error('Usage: npm start "question" ["angle" ...]');
  const connection = await Connection.connect({ address: process.env.TEMPORAL_ADDRESS ?? "localhost:7233" });
  const client = new Client({ connection });
  const result = await client.workflow.execute(researchWorkflow, {
    taskQueue: TASK_QUEUE,
    workflowId: `research-${randomUUID()}`,
    args: [{ question, queries }],
  });
  for (const page of result.pages) {
    console.log(`[${page.status}] ${page.title || page.url}\n  ${page.url}\n  ${JSON.stringify(page.text.slice(0, 300))}\n`);
  }
  console.log(`${result.searches} searches, ${result.pages.length} pages read, $${result.costUsd.toFixed(4)}`);
  await connection.close();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
