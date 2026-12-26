# A restartable document review

Two workers can count headings and words in separate files. A third job combines the results, but only after an operator reviews the inputs. Closing the coordinator after either count leaves all completed work in PostgreSQL.

[Recorded run](../evidence/workflow-history.json) · [Scheduler](../backend/src/workflow.ts) · [Failure tests](../backend/src/integration.test.ts) · [Trials](../evidence/workflow-trials.json)

```mermaid
flowchart LR
    A[README] --> C{Review counts}
    B[SECURITY] --> C
    C -->|approve exact inputs| D[Report]
    C -->|cancel| E[Stop dispatch]
```

## Reproduce

Use a disposable local database. From the repo root run `docker compose up -d postgres`. In `backend` run `npm ci`, `npm run build` and `npm run start:worker`. In a second terminal under `backend` run the following, replacing the uppercase placeholders with the values printed by the preceding command.

```sh
node dist/flow.js demo
node dist/flow.js watch RUN_ID
# Read waiting[0].payload before approving. Use the top-level revision.
node dist/flow.js approve RUN_ID report REVISION DIGEST
node dist/flow.js watch RUN_ID
node dist/flow.js history RUN_ID
```

Each command runs in a fresh process. Stop and restart `watch` at any point. The recorded run counted 2,458 whitespace-delimited words across the two files before this guide was linked. Counts change with the files. Headings are lines starting with one to six hashes and whitespace, including such lines in code examples.

For a custom graph use `node dist/flow.js start graph.json UUID`. Reusing a UUID with the same normalized plan resumes it. A changed plan is rejected. Omit the UUID to create a new run.

```json
{"version":1,"concurrency":2,"steps":[
  {"name":"parse","task":{"type":"markdown_stats","text":"# Introduction"}},
  {"name":"retry","task":{"type":"flaky","fail_until_attempt":1}},
  {"name":"review","needs":["parse","retry"],"approval":true,"task":{"type":"noop"}}
]}
```

## Failure boundaries

- **Two coordinators** lock the same run in sequence. Inserting a job, linking its step and recording a checkpoint share one transaction. A unique run and step key prevents duplicate dispatch. A crash after creating an empty run can be recovered by ticking its UUID.
- **Worker loss** uses existing leases and generation checks. Dependencies advance only from succeeded jobs. A dead letter stops the run and requests cancellation for pending siblings.
- **Pause and resume** control future dispatch. Already queued work can finish. `cancel` stops future dispatch and signals active workers cooperatively. The terminal snapshot records that request, so inspect job events for final cancellation outcomes.
- **Approval** requires the run ID, step, current revision and digest of the proposed input. Changing the checkpoint invalidates old approvals. The digest binds intent only. Anyone with database access can approve. There is no authentication, expiry, remote agent or external tool execution.
- **Recovery cost** is a scan of at most 32 steps per tick. History stores a whole snapshot per observed change. This favors a simple, inspectable replay over efficient storage. `history` never runs a handler. Use public sample text only. No scheduler advances a graph while `watch` is offline, though workers can finish dispatched jobs.

## One local workload

Run `node dist/flow-bench.js 100` three times with one four-slot worker. Eight concurrent clients poll every 25 ms. Each workflow has two small text inputs and an automatic join. The benchmark checks the total and the document without headings on every run. Approval time and startup are excluded.

| Trial | Runs | Workflows/s | Median ms | p95 ms |
| --- | ---: | ---: | ---: | ---: |
| 1 | 100 | 11.90 | 651 | 1,098 |
| 2 | 100 | 8.43 | 855 | 1,599 |
| 3 | 100 | 9.52 | 809 | 1,163 |

All 300 reports passed on a Windows host running Node 22.22.3 and Docker PostgreSQL 17.6. Latency includes queueing and polling. The three-job workflows and the older single-job k6 trials have different workloads and units. These observations do not establish production capacity.
