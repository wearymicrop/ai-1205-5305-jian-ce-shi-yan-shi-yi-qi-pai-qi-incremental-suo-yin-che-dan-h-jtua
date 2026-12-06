# 规格契约与不变量规范 · lab_rig_index (5305)

## 1. 数据结构与算法契约

1. **半开区间机时代数（`rig_calendar_ingest`）**：
   - 所有仪器排期时段统一表示为半开分钟区间 $[s, e)$（$0 \le s < e$），时长 $L = e - s$。
   - 相邻区间 $[s, m)$ 与 $[m, e)$ 合并为 $[s, e)$，端点 $m$ 不重复计量；出现 $e \le s$ 记为 `INVERTED_OR_ZERO_INTERVAL`。
   - 同一台仪器若出现多条版本生效时段 $[v_{1,s}, v_{1,e})$ 与 $[v_{2,s}, v_{2,e})$ 存在交集（$\max(v_{1,s}, v_{2,s}) < \min(v_{1,e}, v_{2,e})$），必须标记 `OVERLAPPING_EFFECTIVE_WINDOW` 冲突。
2. **乐观锁世代指针与原子快照（`bench_gen_pointer`）**：
   - 排期世代指针存放在 SQLite WAL `schedule_generations` 表与原子 JSON 指针文件 `current_pointer.json`（临时文件 + `fsync` + `os.replace`）。
   - 每次切换世代校验 `expected_gen_id == current_gen_id`，陈旧提交抛出 `StaleGenerationError`；世代血缘链必须保持严格无环（DAG）。
3. **分片倒排位图与缓存失效（`cert_shard_posting`）**：
   - 每个检测分片（如 `CHEM-LCMS`、`METAL-ICP`、`MICRO-PCR`）为每台仪器分配位索引 $b \in \mathbb{N}$，用任意精度整数位图表示具备资质项 `assay_code` 的可排仪器集合，与墓碑屏蔽位图 `tombstone_mask` 按位与非 `eligible_mask & ~tombstone_mask` 实时剔除停机仪器。
   - 索引查询缓存键绑定 `(gen_id, policy_hash, shard_id, cert_tuple)`，世代或配置变更自动失效。
4. **校准漂移撤单回滚与僵尸回收（`calib_drift_rollback` & `dead_booking_reaper`）**：
   - 当仪器计量漂移 $|\Delta\sigma| > \text{drift\_sigma\_threshold}$ 或标样核查失败时，生成撤排回滚清单，对 `[drift_since, downtime_end)` 内已有预约执行墓碑标记并推进或回切世代指针。
   - 回收器扫描墓碑或 TTL 超期预约，将非失准仪器的剩余有效机时归还可用池，失准仪器时段转入隔离机时池。
5. **多路校准融合、批不变性与数值稳定（`assay_slot_planner`）**：
   - 融合资质匹配分（量纲 `0..100`）、交期邻近分（`0..1`）与历史一次通过率对数几率：先用**固定世代先验均值/标准差**做 Z-Score 校准与 RRF 秩融合，再用逆倾向加权 $w_{\text{ips}}(r) = (r + 1)^\gamma$ 纠偏尾部高质仪器，保证单路原始分放大 100 倍不改变秩融合结果。
   - 概率归一化采用最大值平移 `LogSumExp`，兼容 $\pm 500$ 极端分值且与 `Decimal` 参考基线误差 $< 10^{-6}$。
   - 批推理严格满足 `Batch Invariance`：所有归一化使用锁定先验统计量并传播有效槽位掩码，单条评分（`batch=1`）与混长补齐批评分（`batch=8`）逐槽位误差 $< 10^{-6}$。
   - 空正例或零可用槽位查询返回 `NO_ELIGIBLE_SLOTS` / `EMPTY_POSITIVES`，不发生除零异常。
6. **机时守恒核验（`lab_snapshot_audit`）**：
   - 对每台仪器核验：
     $$T_{\text{total}} = T_{\text{free}} + T_{\text{active\_booked}} + T_{\text{quarantined}} + T_{\text{reaped\_tombstone}}$$
     同时校验 SQLite WAL 世代指针与原子 JSON 快照文件摘要一致。
7. **同资质整批排期、全程召回与零重叠落账（`assay_slot_planner/batch.py` + `batch_scheduling/`）**：
   - 现有排期入口（`AssaySlotPlannerService.plan_batch`、CLI `batch` / `plan --input`、`POST /api/planner/batch` 与 `POST /api/planner/schedule` 的 `requests` 数组）接收多张同资质检测单 `BatchOrder`（含 `priority` / `urgent`）。
   - **全档期召回**：对每单遍历资质位图命中的全部仪器，将其全部归一化半开空闲段先扣除已落账 ACTIVE/HOLD 占用，再与请求时窗求交；每个够用段（时长 ≥ `duration_minutes`）展开为所有整数分钟可行起点。首段被占后必须继续召回并分配后续段，严禁只取 `windows[0]`。
   - **策略**：`BATCH_OPTIMAL`（默认）先最大化整批接受数（可行时整批零拒单），再最大化校准融合分总和，允许订单让出最优排位改投后续段/其他仪器；`URGENT_FIRST` 按 `(urgent/priority 层级, -priority, window_start, request_id)` 排序，急单优先占用最早高分窗。
   - **零重叠硬不变量**：同批任意两张预约在同一仪器上的半开区间不得相交（相邻 `[a,b)` 与 `[b,c)` 合法）；分配结果经 `verify_assignments_disjoint` 校验，落库经 `GenerationSnapshotStore.commit_batch_bookings` 在单个 `BEGIN IMMEDIATE` 事务内对既有 ACTIVE/HOLD 行与同批行做相交校验，冲突抛 `BOOKING_OVERLAP` 并整批回滚；工作区 `schedule_lock` 串行化同进程并发，WAL 守卫兜底跨线程/跨进程。
   - **落账与对账**：批次预约写入 `rig_bookings`（ACTIVE），随后按扣减后的半开区间重建各仪器 `free_intervals` 与 `total_free_minutes`，并以 CAS 推进新世代、原子写入含 `free_minutes_by_rig`（剩余机时）与批次摘要的 JSON 快照；`BatchReconciliation` 逐仪器核验 `free_before - batch_booked == free_after == 快照剩余` 且 WAL 落账分钟数一致，再运行机时守恒审计，`reconciled` 必须与 `conserved`、`pointer_parity_ok` 同时为真。

## 2. 退化样本原因码表

| 原因码 | 触发模块 | 语义 |
|---|---|---|
| `INVERTED_OR_ZERO_INTERVAL` | `rig_calendar_ingest` | 输入区间 `end <= start` |
| `OVERLAPPING_EFFECTIVE_WINDOW` | `rig_calendar_ingest` | 同仪器版本生效窗口重叠 |
| `STALE_GENERATION_CONFLICT` | `bench_gen_pointer` | 乐观锁期望世代与当前世代不符 |
| `LINEAGE_CYCLE_DETECTED` | `bench_gen_pointer` | 世代血缘链成环 |
| `RIG_TOMBSTONED_DRIFT` | `calib_drift_rollback` | 仪器因计量漂移被墓碑停排 |
| `NO_ELIGIBLE_SLOTS` | `assay_slot_planner` | 满足资质与时窗的可用机时为空 |
| `EMPTY_POSITIVES` | `assay_slot_planner` | 评测查询无正例标签，跳过除零 |
| `CONSERVATION_MISMATCH` | `lab_snapshot_audit` | 仪器机时守恒方程或指针快照不一致 |
| `BOOKING_OVERLAP` | `core.generation_store` / `batch_scheduling` | 同仪器新预约与既有 ACTIVE/HOLD 预约或同批时段半开区间相交（一机双订超卖） |
| `BATCH_CAPACITY_EXHAUSTED` | `assay_slot_planner.batch` | 整批全局分配后仍无无冲突可行档期，订单被拒 |
| `BATCH_SEARCH_BUDGET_FALLBACK` | `assay_slot_planner.batch` | 最优 DFS 触及节点预算，回退到始终无冲突的贪心 incumbent |
