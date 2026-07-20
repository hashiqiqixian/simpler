# Two Kinds of Dependency: WAIT/RETAIN Split + Transitive Reduction

Design and status doc for the `tensormap_and_ringbuffer` dependency-flag
work, reimplementing issue #1375 on current `main` (a2a3 first, a5 after
human confirmation). Supersedes the `feat/two-kinds-of-dep` prototype
(commit `69ea5c66`), which must not be cherry-picked: it predates the
early-dispatch wiring flow and carries a payload-init ordering bug.

## 1. Problem

One physical dependency edge today carries two independent semantics:

- **WAIT / readiness**: the consumer cannot become ready until the
  producer completes (`fanin_count` / `fanin_refcount`, producer fanout
  notification).
- **RETAIN / lifetime**: the producer's slot and packed output buffer
  must stay alive until the consumer releases (`fanout_count` /
  `fanout_refcount`, reclaimed at `CONSUMED`).

Coupling them blocks safe transitive reduction: in `A -> B -> C` plus
direct `A -> C`, the direct WAIT is redundant (ordering is transitive)
but RETAIN is not (C may read A's packed output; `A -> B -> C` does not
keep A's output allocated). The target end state per #1375:

- creator (`owner_task_id`) edge: `WAIT | RETAIN`
- tensormap modifier edge: `WAIT`
- explicit edge: caller-selectable, default `WAIT | RETAIN`
- duplicate discoveries of the same `(producer, consumer)` pair: flags
  OR-merged, never first-wins
- reduction over the WAIT subgraph only: `WAIT|RETAIN -> RETAIN-only`
  when another WAIT path connects the pair; edge removed only when no
  flags remain

## 2. Why reimplement (prototype retrospective)

Kept ideas (validated on the prototype: no perf regression, race fixed):

- classify creator vs tensormap deps at discovery
- compact per-edge kind storage
- WAIT-only edges drop their lifetime pin early (after wiring)

Discarded:

- 1-bit `DepKind` (RESOURCE/EXECUTION) — cannot express RETAIN-only, so
  the target reduction is unrepresentable
- `fanin_inline_dep_kind_mask` side field — written before
  `payload.init()`, zeroed by it (known bug); a mask field in the
  payload is avoidable altogether (see storage below)
- the wiring base — main has since landed early-dispatch
  (#1304/#1319/#1326/#1328/#1329/#1331/#1336/#1340) and predicated
  dispatch (#1314), which re-derived the wiring/fast-path invariants

## 3. Design on current main

### 3.1 Storage: tag the producer pointer, 2 bits

Edges are bare `PTO2TaskSlotState*` values in two stores:

- inline fanin array in `PTO2TaskPayload` (64 entries)
- `PTO2FaninSpillEntry` in the per-ring fanin pool (one pointer each)

`PTO2TaskSlotState` is `alignas(64)`, so pointer bits [1:0] are zero.
The tagged value is wrapped in a dedicated trivially-copyable type
`PTO2TaggedSlotPtr` (`make()` tags, `slot()` untags, `flags()` reads),
so dereferencing a still-tagged pointer is a compile error rather than
silent corruption. Both stores keep their exact current size/layout
(all `static_assert`s unchanged); no new payload field means nothing
for `payload.init()` to clobber — the prototype's bug class is
impossible by construction. The fanout `PTO2DepListEntry::slot_state`
(consumer pointer) uses the same encoding so the completion walk can
recognize WAIT-only edges.

Alignment is guarded at three levels: the `alignas(64)` type contract,
a `static_assert(alignof(PTO2TaskSlotState) >= 4)`, and a cold-path
`always_assert` on the suballocated `slot_states` base in both
`init_data_from_layout` and `reset_for_reuse` (the SM layout walks
64-byte-aligned segments today, but only the assert keeps that loud).

All fanin reads go through `for_each_fanin_storage`
(`pto_ring_buffer.h`), which untags and hands `(slot_state, flags)` to
the callback.

```cpp
enum PTO2DepFlags : uint8_t {  // bitmask, plain enum per codestyle
    PTO2_DEP_NONE   = 0,
    PTO2_DEP_WAIT   = 1 << 0,
    PTO2_DEP_RETAIN = 1 << 1,
};
```

### 3.2 Discovery: provenance -> flags, OR-merge dedup

`compute_task_fanin`'s emit callback gains a flags argument
(`emit(producer_task_id, flags)`); the dep_gen replay oracle lambda
takes and ignores it, the annot mirror already classifies
creator/tensormap/explicit and stays bit-equivalent.

| source                             | flags            |
| ---------------------------------- | ---------------- |
| Step A creator (`owner_task_id`)   | `WAIT \| RETAIN` |
| Step B tensormap modifier          | `WAIT`           |
| explicit `set_dependencies`        | `WAIT \| RETAIN` |
| explicit `set_execution_deps` (new)| `WAIT`           |

Dedup in `append_fanin_or_fail` currently collapses duplicates via an
epoch-stamped seen array, first-wins. First-wins is wrong under flags:
a tensormap hit (WAIT) followed by a creator hit on the same producer
must still gain RETAIN. The seen array gains a parallel index array
(`fanin_seen_index[ring][slot]`, valid iff epoch matches — no reset
cost) so a dedup hit can OR the new flags into the existing entry.
Claim accounting is unchanged: one `fanout_count++` per unique pair,
under the producer's `fanout_lock`, atomic with the generation/CONSUMED
check.

### 3.3 Pin protocol (lifetime accounting per edge kind)

The submit-time `fanout_count++` claim pins the producer slot's
generation until the edge's final disposition. What happens next
depends on the flags:

| edge flags     | fanout entry wired | pin released at              |
| -------------- | ------------------ | ---------------------------- |
| `WAIT\|RETAIN` | yes (if live)      | consumer `on_task_release`   |
| `WAIT` only    | yes (if live)      | producer completion fanout walk |
| `RETAIN` only  | no                 | consumer `on_task_release`   |

Release points that must each handle WAIT-only pins:

1. Producer completion fanout walk (live-fanin path): the fanout entry
   carries the edge flags (same pointer-tag encoding as fanin storage);
   the walk releases WAIT-only pins on the scheduler thread and runs one
   batched CONSUMED check per producer. This keeps per-edge atomics off
   the orchestrator submit path.
2. Wiring, for WAIT-only edges on already-completed producers: no
   fanout node exists for them, so the pin is released in
   `wire_fanin_task` directly.
3. all-producers-completed fast path: no wiring happens, so WAIT-only
   pins are released inline there.
4. zero-WAIT fast path: no WAIT edges exist; RETAIN pins persist and
   are released by `on_task_release` as usual.

`on_task_release` releases only RETAIN-flagged entries — WAIT-only
edges are already gone from the refcount by then. RETAIN-only edges
never create a fanout node, so they cost no completion-time traversal.

Invariants preserved: `CONSUMED iff fanout_refcount == fanout_count`;
the scope bit stays orthogonal; the heap/task deadlock detector's
`rc == (fc & ~SCOPE_BIT) && COMPLETED` condition keeps its meaning
("only scope_end can release the head") — WAIT-only early release just
reaches that state sooner, which is the same state.

### 3.4 Readiness and early-dispatch accounting

- `fanin_count = wait_edge_count + 1` (was: total edge count + 1).
- Fast-path selection keys on `wait_edge_count`, not total edges:
  `wait == 0` -> immediate-ready path; `all WAIT producers completed`
  -> seed path; else wire live.
- `fanin_actual_count` keeps meaning *storage length* (all edges,
  incl. RETAIN-only) — the spill/inline walks and profiling depend on
  it.
- Early-dispatch candidacy compares `dispatch_fanin` against the WAIT
  producer count. Today that is `fanin_actual_count`; with RETAIN-only
  edges present it must be `fanin_count - 1`. RETAIN-only producers
  never propagate (no fanout entry) and are excluded from the
  wiring-time seed and the `all_claimed_fanin_allow_early_resolve`
  gate, so the counter and its target stay consistent.
- `all_claimed_fanin_completed` becomes "all WAIT producers completed"
  (RETAIN-only producers are irrelevant to readiness).

### 3.5 Transitive reduction: online, depth-1, at submit

Reduction runs once per task, after fanin discovery (flags finalized)
and before the payload storage write — never on the scheduler, no
concurrent-mutation hazard. Scope: auto scopes only; manual scopes stay
conservative per #1375.

For each candidate edge `A -> C` with `WAIT|RETAIN`, for each sibling
producer `B != A` of C with WAIT set:

1. require `A` and `B` on the same ring and `A.local < B.local`
   (submit order: A cannot be B's producer otherwise — this also kills
   slot-reuse aliasing, since slot s held A continuously from A's
   submit while A stays pinned by C's own claim);
2. scan B's stored fanin (WAIT-flagged entries only — only WAIT edges
   carry ordering) for a pointer equal to A's slot_state;
3. on a hit, the WAIT path `A -> B -> C` exists: clear WAIT on
   `A -> C`, leaving RETAIN-only.

Soundness: B is pinned by C's claim, so B's payload bytes are stable.
Entries are compared by pointer, never dereferenced, so a stale entry
pointing at a reused slot cannot fabricate a path: condition (1)
requires A to have been submitted before B, and A's slot cannot have
held a different task at B's submit time while A is still live.

Depth-1 catches the canonical `A -> B -> C` / direct-`A -> C` pattern
(the issue's example, and the dense creator-fanout shape in paged
attention style graphs). Deeper chains stay conservative; a full
bitset-closure pass at scope close is a possible phase 2 (its readiness
benefit is limited to tasks still pending at scope close, so it is not
the primary lever).

### 3.6 Explicit WAIT-only API

`Arg` gains `set_execution_dependencies(deps, count)` alongside
`set_dependencies` (unchanged, conservative `WAIT|RETAIN`). STEP 1
processes both lists with their respective flags. Intended for codegen
in manual scopes that knows an explicit dep protects ordering only.

### 3.7 DFX / replay

dep_gen replay already records edge provenance
(`explicit|creator|tensormap` in deps.json), from which construction
flags derive deterministically; the emit-signature change keeps the
oracle/annot differential intact. Recording the runtime's reduction
decisions (which edges were downgraded to RETAIN-only) is a follow-up;
phase 1 adds a DFX-gated reduction counter for validation.

## 4. Non-goals / later phases

- depth >= 2 / full transitive closure reduction (bitset closure at
  scope close)
- a5 port (after a2a3 passes and human confirms; file set mirrors)
- deps.json schema change for runtime reduction results
- codegen adoption of `set_execution_dependencies`

## 5. Test plan

1. sim (`--platform a2a3sim`): `dummy_task`, `dep_gen`,
   `dep_gen_chain`, `spmd_basic`, `spmd_multiblock_mix`,
   `mixed_example`, `vector_example` — behavior preserved.
2. dep_gen ST: oracle/annot differential still passes after the emit
   signature change (flags round-trip through discovery).
3. onboard a3: `batch_paged_attention` (the prototype's race repro),
   `alternating`, then the tmr benchmark suite vs upstream/main —
   same pass set, device time within noise.
4. reduction validation: DFX-gated counter + golden-output correctness
   on reduction-heavy graphs (paged attention family).

## 6. Status

- [x] design doc
- [x] flags storage + provenance + pin protocol + release filtering
      (pointer-tag 2-bit flags in inline + spill fanin storage and in
      fanout dep-pool entries; OR-merge dedup via epoch|index seen
      array; WAIT-only pin released in the producer completion fanout
      walk / at wiring for pre-completed producers / in the
      all-completed fast path; `on_task_release` releases RETAIN only;
      early-dispatch candidacy target is `fanin_count - 1`)
- [x] online depth-1 reduction (`reduce_transitive_waits`, auto scopes
      only, per-sibling pred-set scan, DFX counter `reduced_wait_edges`)
- [x] replay/annot adaptation (oracle emit signature; annot unchanged)
- [x] verification: sim a2a3 tmr suite 47/47; onboard via task-submit
      9/9 core cases; benchmark 8/8 cases pass
- [ ] `set_execution_dependencies` explicit WAIT-only API — deferred:
      needs a dep_gen record format change (shared header) so replay
      stays complete; discuss before landing
- [ ] a5 port (after human confirmation)

## 7. Open perf question (batch_paged_attention)

Benchmark vs merge-base (same device, ABAB-interleaved, `-n 20`):
`batch_paged_attention (Case1)` Eff +3.5% / Orch +4.8%; all other
benchmark cases within noise. The reduction does fire on this graph:
1024 edges/op downgraded to RETAIN-only (25% of tasks, chained
creator-fanout pattern) — the sched side just does not get faster
enough to offset the orch-side scan cost.

Line-level decomposition of the Orch delta (+~140us on ~2.9ms, from
`SIMPLER_ORCH_PROFILING` laps + temporary sub-phase counters). All
values are HEAD-minus-base deltas; line numbers refer to
`src/a2a3/runtime/tensormap_and_ringbuffer/runtime/`:

- **+~28us** — param_copy, reduce cache fill
  `pto_orchestrator.cpp:560-566` (called from `:1109`): per-edge
  `edge_slot()`/`edge_flags()` + `edge_slots[i]->task->task_id.raw`
  (SM descriptor read) filling the stack caches.
- **+~20us** — param_copy, reduce pred-set walk
  `pto_orchestrator.cpp:590-599`: 1024 sibling-fanin walks via
  `for_each_fanin_slot_state(*edge_slots[b]->payload, ...)` (1 entry
  each).
- **+~90 -> ~60us** — param_copy, reduce scan loops
  `pto_orchestrator.cpp:579-588` (has_earlier) and `:603-617`
  (membership): O(n·candidates) register scans; flags stack-cached at
  `:557-566` (139 -> 111us incl. walk).
- **+~15-40us** — lookup+dep, `append_fanin_or_fail`:
  `seen_index` uint64 RMW `pto_orchestrator.cpp:262-269`, tagged
  store + `wait_count +=` `:386-388` (inline) and `:405-408` (spill),
  `merge_flags` on dedup hit `:378`.
- **+~25us** — fanin+ready: `all_claimed_*` flag checks
  `pto_orchestrator.cpp:412-433`, wire flag branch + WAIT-only
  completed-producer release `:469-477`, all-completed fast-path
  WAIT-only release walk `:1208-1212`.
- **+0 (was +100us, fixed)** — alloc: `PTO2TaggedSlotPtr`
  `pto_runtime2_types.h:211,214` — per-submit 512B array zero-init,
  removed via trivial default ctor.

Options (undecided): keep as-is, cap the reduction attempt (fanin
degree / per-sibling walk budget), gate it behind an opt-in flag, or
defer reduction to a scope-close bitset pass that amortizes the walks.
Investigation artifacts: `tmp/perf_investigation_20260719/`
(device-log profiling blocks, back-to-back benchmark captures).
