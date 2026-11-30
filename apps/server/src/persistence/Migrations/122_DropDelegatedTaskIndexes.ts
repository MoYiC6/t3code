import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  // Delegated tasks are gone, so no read uses the indexes migrations 79 and 101 built for them.
  yield* sql`DROP INDEX IF EXISTS orchestration_v2_projection_runs_delegated_delivery_idx`;
  yield* sql`DROP INDEX IF EXISTS orchestration_v2_projection_threads_subagent_result_idx`;
  yield* sql`DROP INDEX IF EXISTS orchestration_v2_projection_runs_delegated_task_idx`;
  yield* sql`DROP INDEX IF EXISTS orchestration_v2_projection_messages_delegated_task_idx`;
});
