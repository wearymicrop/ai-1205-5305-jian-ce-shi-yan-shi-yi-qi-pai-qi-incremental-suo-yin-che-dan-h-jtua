> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# lab_rig_index (5305)

Pure Python 3.11 standard library incremental scheduling index and calibration-drift rollback engine for third-party testing laboratories.

## Architecture

- `src/lab_rig_index/core/generation_store.py`: SQLite WAL persistence + atomic JSON generation pointer snapshot storage with optimistic concurrency control.
- `src/lab_rig_index/rig_calendar_ingest/`: Half-open `[start, end)` time-interval algebra and overlapping effective-window conflict detection.
- `src/lab_rig_index/bench_gen_pointer/`: Optimistic-locked schedule generation pointer switcher with lineage cycle prevention and rollback restore.
- `src/lab_rig_index/cert_shard_posting/`: Shard-wise inverted integer bitmask & posting index with generation + policy-hash cache invalidation.
- `src/lab_rig_index/calib_drift_rollback/`: Metrology calibration drift alert processor, affected slot revocation, and rollback manifest builder.
- `src/lab_rig_index/dead_booking_reaper/`: Two-phase tombstone & TTL expired booking reaper reclaiming non-drifted machine hours.
- `src/lab_rig_index/assay_slot_planner/`: Multi-channel RRF/Z-score calibrated & IPS-debiased slot planner with LogSumExp stability, batch invariance, and safe empty-positive evaluation. `batch.py` adds cohort-wide full-segment recall, `BATCH_OPTIMAL` max-accept / `URGENT_FIRST` allocation, and strict same-rig no-overlap invariants.
- `src/lab_rig_index/batch_scheduling/` (+ `batch_scheduler.py` facade): Persisted batch orchestration — WAL booking with overlap guard, remaining machine-hour records, atomic generation snapshot sync, and minute-exact batch reconciliation.
- `src/lab_rig_index/lab_snapshot_audit/`: Minute-level machine-hour conservation verifier and SQLite-to-JSON generation snapshot parity auditor.
- `src/lab_rig_index/cli.py`: Structured JSON CLI (`demo`, `degraded`, `plan`, `rollback`, `audit`).
- `src/lab_rig_index/server.py`: Standard library `ThreadingHTTPServer` using URL path segment split routing (`GET /healthz`, `GET /routes`, and module JSON routes on port `18405`).

## Quick Verification

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m lab_rig_index.cli demo
PYTHONPATH=src python3 -m lab_rig_index.cli degraded
PYTHONPATH=src python3 -m lab_rig_index.cli batch --input sample_data/batch_requests.json
```

Batch entry points:

- CLI: `python3 -m lab_rig_index.cli batch --input <batch.json>` (add `--strategy URGENT_FIRST`, `--dry-run`, `--new-gen gen-xxxx`); `plan --input <batch.json>` also accepts a cohort through the original plan entry.
- HTTP: `POST /api/planner/batch` with `{"batch_id": "...", "strategy": "BATCH_OPTIMAL", "requests": [...]}`; `POST /api/planner/schedule` accepts the same `requests` array and routes to the batch flow.
- Python: `LabIndexWorkspace(...).schedule_batch(request_dicts)` or `AssaySlotPlannerService.plan_batch(...)` for the pure conflict-free plan.
