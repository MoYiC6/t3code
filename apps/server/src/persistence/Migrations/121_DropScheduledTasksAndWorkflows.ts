import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  // Scheduled tasks and workflows are gone from the app. Rows that reference
  // scheduled_tasks go first, since foreign keys are on.
  yield* sql`DROP TABLE IF EXISTS scheduled_task_webhook_replay_keys`;
  yield* sql`DROP TABLE IF EXISTS scheduled_task_webhook_pending`;
  yield* sql`DROP TABLE IF EXISTS scheduled_task_webhook_deliveries`;
  yield* sql`DROP TABLE IF EXISTS scheduled_task_webhook_relay_deliveries`;
  yield* sql`DROP TABLE IF EXISTS scheduled_tasks`;

  yield* sql`DROP TABLE IF EXISTS workflow_run_references`;
  yield* sql`DROP TABLE IF EXISTS workflow_pool_places`;
  yield* sql`DROP TABLE IF EXISTS workflow_store`;
  yield* sql`DROP TABLE IF EXISTS workflow_hooks`;
  yield* sql`DROP TABLE IF EXISTS workflow_triggers`;
  yield* sql`DROP TABLE IF EXISTS workflow_signals`;
  yield* sql`DROP TABLE IF EXISTS workflow_marks`;
  yield* sql`DROP TABLE IF EXISTS workflow_mail`;
  yield* sql`DROP TABLE IF EXISTS workflow_waits`;
  yield* sql`DROP TABLE IF EXISTS workflow_steps`;
  yield* sql`DROP TABLE IF EXISTS workflow_runs`;
});
