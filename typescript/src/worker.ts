// npm run worker (TEMPORAL_ADDRESS defaults to localhost:7233)
import { NativeConnection, Worker } from "@temporalio/worker";
import * as activities from "./activities";

export const TASK_QUEUE = "specstream-research";

async function main() {
  const connection = await NativeConnection.connect({ address: process.env.TEMPORAL_ADDRESS ?? "localhost:7233" });
  const worker = await Worker.create({
    connection,
    namespace: process.env.TEMPORAL_NAMESPACE ?? "default",
    taskQueue: TASK_QUEUE,
    workflowsPath: require.resolve("./workflows"),
    activities,
  });
  console.log(`worker on ${TASK_QUEUE}`);
  await worker.run();
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exit(1);
  });
}
