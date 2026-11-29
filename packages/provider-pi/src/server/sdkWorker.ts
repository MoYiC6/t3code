// @effect-diagnostics nodeBuiltinImport:off - worker thread entry for the in-process Pi SDK host.
import * as NodeWorkerThreads from "node:worker_threads";

import { runPiSdkHost } from "./sdkHost.ts";
import type { PiSdkWorkerData } from "./sdkProtocol.ts";

const port = NodeWorkerThreads.parentPort;
if (port === null) throw new Error("The Pi SDK worker must run in a worker thread.");
await runPiSdkHost(port, NodeWorkerThreads.workerData as PiSdkWorkerData);
