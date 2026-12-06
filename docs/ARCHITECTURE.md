# 架构与核心设计 · lab_rig_index (5305)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：针对第三方检测机构仪器机时增量流与资质倒排索引，实现半开区间 `[start, end)` 机时代数、分片级倒排位图与墓碑掩码、SQLite WAL + 原子 JSON 快照乐观锁世代切换、计量失准撤排回滚与僵尸预约回收、多路校准与批不变槽位重排及分钟级机时守恒核验。
- **业务场景**：检测实验室排程工程师与计量质控主管在仪器发生校准漂移或新增资质排期时，保障机时索引原子切换、失准仪器零误派与机时守恒。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 归并半开 `[start, end)` 空闲时段并检测有效窗重叠 | `POST /api/calendar/ingest` | `src/lab_rig_index/rig_calendar_ingest/contracts.py` `src/lab_rig_index/rig_calendar_ingest/interval_algebra.py` `src/lab_rig_index/rig_calendar_ingest/service.py` | `tests/test_rig_calendar_ingest.py` |
| `排期世代指针乐观切换` | 原子推进或回退排期世代并校验 WAL 与 JSON 指针一致性 | `src/lab_rig_index/bench_gen_pointer/contracts.py` `src/lab_rig_index/bench_gen_pointer/epoch_pointer.py` `src/lab_rig_index/bench_gen_pointer/service.py` | `tests/test_bench_gen_pointer.py` |
| `分片资质倒排位图索引` | 维护分片级整数位图索引、墓碑掩码与世代缓存失效 | `src/lab_rig_index/cert_shard_posting/contracts.py` `src/lab_rig_index/cert_shard_posting/shard_bitmask.py` `src/lab_rig_index/cert_shard_posting/service.py` | `tests/test_cert_shard_posting.py` |
| `计量失准撤排回滚清单` | 匹配失准停机半开窗口、撤单并生成不可变回滚清单 | `src/lab_rig_index/calib_drift_rollback/contracts.py` `src/lab_rig_index/calib_drift_rollback/drift_revoker.py` `src/lab_rig_index/calib_drift_rollback/service.py` | `tests/test_calib_drift_rollback.py` |
| `失效与墓碑预约回收器` | 两阶段扫描超期占位与失准墓碑并向健康仪器回收机时 | `src/lab_rig_index/dead_booking_reaper/contracts.py` `src/lab_rig_index/dead_booking_reaper/tombstone_gc.py` `src/lab_rig_index/dead_booking_reaper/service.py` | `tests/test_dead_booking_reaper.py` |
| `资质槽位多路校准规划` | 融合多路量纲分值、IPS 曝光纠偏、批不变评分与离线评测 | `src/lab_rig_index/assay_slot_planner/contracts.py` `src/lab_rig_index/assay_slot_planner/slot_scorer.py` `src/lab_rig_index/assay_slot_planner/service.py` | `tests/test_assay_slot_planner.py` |
| `同资质整批排期与落账对账` | 全档期召回、整批零拒单最优/急单优先分配、同仪器零重叠、WAL 重叠守卫、剩余机时与世代快照同步、批次对账（入口 `POST /api/planner/batch`、CLI `batch`） | `src/lab_rig_index/assay_slot_planner/batch.py` `src/lab_rig_index/batch_scheduling/` `src/lab_rig_index/batch_scheduler.py` | `tests/test_batch_scheduling.py` |
| `机时守恒与快照对账` | 核验初始、可用、已排与隔离机时守恒及指针快照哈希 | `src/lab_rig_index/lab_snapshot_audit/contracts.py` `src/lab_rig_index/lab_snapshot_audit/conservation_verifier.py` `src/lab_rig_index/lab_snapshot_audit/service.py` | `tests/test_lab_snapshot_audit.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 相邻机时 `[60, 120)` 与 `[120, 180)` 合并及零长/倒置区间：全链路采用半开区间 `[start, end)` 代数并显式拒绝 `end <= start` | `src/lab_rig_index/rig_calendar_ingest/interval_algebra.py:12` | `tests/test_rig_calendar_ingest.py::TestRigCalendarIngest::test_adjacent_half_open_intervals_merge_without_double_count` |
| INV-02 | 同台仪器下两条版本生效时间窗产生交集：按起止排序扫描全部生效窗并输出 `OVERLAPPING_EFFECTIVE_WINDOW` | `src/lab_rig_index/rig_calendar_ingest/interval_algebra.py:101` | `tests/test_rig_calendar_ingest.py::TestRigCalendarIngest::test_overlapping_effective_windows_flagged` |
| INV-03 | 多操作员携带过期 `gen_id` 并发推进排期或触发回滚：SQLite WAL 事务内校验 `expected_active_gen_id == actual_active` | `src/lab_rig_index/bench_gen_pointer/service.py:53` | `tests/test_bench_gen_pointer.py::TestBenchGenPointer::test_optimistic_lock_rejects_stale_expected_gen_id` |
| INV-04 | 槽位排序融合打分出现 `±500` 极端对数分值：最大值平移 `logsumexp_stable` 与 `masked_softmax_stable` 对齐 `Decimal` 基线 | `src/lab_rig_index/assay_slot_planner/slot_scorer.py:15` | `tests/test_assay_slot_planner.py::TestAssaySlotPlanner::test_extreme_logits_logsumexp_and_decimal_parity` |
| INV-05 | 查询无可用仪器槽位或离线评测查询无正例标签：返回 `NO_ELIGIBLE_SLOTS` 与 `EMPTY_POSITIVES` 标记且安全聚合 | `src/lab_rig_index/assay_slot_planner/slot_scorer.py:126` | `tests/test_assay_slot_planner.py::TestAssaySlotPlanner::test_offline_evaluation_handles_empty_positives_without_div_zero` |
| INV-06 | 资质分 `0..100` 与交期分 `0..1` 直接相加及尾部暴露偏置：采用分位秩融合 `RRF` + 并列平均秩 + `IPS` 逆倾向加权纠偏 | `src/lab_rig_index/assay_slot_planner/slot_scorer.py:68` | `tests/test_assay_slot_planner.py::TestAssaySlotPlanner::test_channel_scale_invariance_and_ips_tail_lift` |
| INV-07 | 单条请求（`batch=1`）与含补齐无效槽位批请求（`batch=8`）评分不一致：严格按请求独立传播 `is_valid` 掩码，批评分误差 `<1e-6` | `src/lab_rig_index/assay_slot_planner/service.py:133` | `tests/test_assay_slot_planner.py::TestAssaySlotPlanner::test_batch_invariance_single_vs_heterogeneous_padded_batch` |
| INV-08 | 世代切换或配置哈希变更后仍命中旧分片缓存或血缘成环：查询缓存键绑定 `(gen_id, policy_hash)` 并在提交前校验血缘无环 | `src/lab_rig_index/cert_shard_posting/service.py:80` | `tests/test_cert_shard_posting.py::TestCertShardPosting::test_tombstone_excludes_rig_and_invalidates_cache` |
| INV-09 | 多张同资质单挤进一台仪器首个档期、后续空闲段浪费：每单召回全部够用半开段与全部分钟可行起点；`BATCH_OPTIMAL` 先最大化整批接受数（可让出最优排位换整批零拒单），`URGENT_FIRST` 让急单占早窗 | `src/lab_rig_index/assay_slot_planner/batch.py:1` | `tests/test_batch_scheduling.py::TestBatchAllocation::test_optimal_batch_uses_later_segment_for_second_order_zero_rejection` |
| INV-10 | 同批或并发落到同一仪器的预约时段严禁重叠：分配结果互斥校验 + `commit_batch_bookings` 单事务相交守卫（既有 ACTIVE/HOLD 与同批行），工作区锁串行化，冲突 `BOOKING_OVERLAP` 整批回滚并返回 409 | `src/lab_rig_index/core/generation_store.py:325` | `tests/test_batch_scheduling.py::TestBatchPersistenceReconciliation::test_concurrent_batch_calls_never_overbook_same_rig` |
| INV-11 | 排期落盘后剩余机时与版本快照同步落账、批次对账严丝合缝：预约入 WAL → 区间减法重建空闲机时 → CAS 推进世代并原子写 `free_minutes_by_rig` → `BatchReconciliation` 逐仪器等式核验 + 守恒审计 | `src/lab_rig_index/batch_scheduling/service.py:1` | `tests/test_batch_scheduling.py::TestBatchPersistenceReconciliation::test_persisted_batch_syncs_bookings_records_snapshot_and_reconciles` |
