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

### 3.5 Transitive reduction (deferred — not in this branch)

This branch intentionally ships only the attribute split; no WAIT
deduplication is performed. The follow-up reduction work (tracked
separately) can build on these flags: run reduction over the WAIT
subgraph only, downgrade `WAIT|RETAIN -> RETAIN-only` when another
WAIT path connects the pair, and keep the edge as RETAIN-only while
lifetime requires it.

A depth-1 online design was prototyped and measured on this branch
(commit `367fd6e9`, removed in the flags-only cleanup): at submit
time, for each `WAIT|RETAIN` candidate A->C, scan each WAIT sibling
B's stored fanin for A (same ring, A.id < B.id, pointer-compare
only). It fired 1024 edges/op on batch_paged_attention but cost
~60-90us of orchestrator time there (see section 7), with no
measurable sched-side win on that graph — so it was pulled from this
branch. The soundness arguments (claim-pinned payloads, id-order
anti-aliasing) remain valid for the future implementation.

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
the runtime currently records no reduction (deferred, see 3.5).

## 4. Non-goals / later phases

- any WAIT deduplication / transitive reduction (deferred per scope
  decision; the measured depth-1 prototype is documented in 3.5,
  including the scope-close bitset alternative)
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
- [x] flags-only scope: depth-1 reduction prototyped, measured, and
      removed again (section 3.5); branch ships attribute split only
- [x] replay/annot adaptation (oracle emit signature; annot unchanged)
- [x] verification: sim a2a3 tmr suite 47/47; onboard via task-submit
      9/9 core cases; benchmark 8/8 cases pass
- [ ] `set_execution_dependencies` explicit WAIT-only API — deferred:
      needs a dep_gen record format change (shared header) so replay
      stays complete; discuss before landing
- [ ] a5 port (after human confirmation)

## 7. Perf notes (batch_paged_attention)

Benchmark vs merge-base (same device, ABAB-interleaved, `-n 20`),
flags-only build as shipped on this branch: 7/8 benchmark cases within
noise; `batch_paged_attention (Case1)` Eff +2.1% / Orch +2.9%
(+~75us orch on ~2.9ms) — the residual cost of the flags machinery
itself: per-edge tag/seen-index accounting in `append_fanin_or_fail`,
flag branches in the wire/fast paths, and WAIT-only pin releases.
`paged_attention_unroll_manual_scope (Case2)` measured +2.7% here but
drifts ±3% across sessions; treated as noise.

Historical decomposition (reduction-inclusive builds, commit
`367fd6e9` era, for the follow-up reduction work): the depth-1
reduction added ~60-90us orch on this graph — cache fill ~28us
(`reduce_transitive_waits` stack caches), sibling pred-set walks
~20us (1024/op), scan loops ~90 -> ~60us (O(n·candidates); stack
flag caches helped 139 -> 111us), while firing 1024 edge downgrades
per op with no measurable sched-side win. A separate ~+100us bug
(per-submit zero-init of the builder's 64-entry tagged array) was
found and fixed via trivial default construction of
`PTO2TaggedSlotPtr`. Investigation artifacts:
`tmp/perf_investigation_20260719/` (device-log profiling blocks,
back-to-back benchmark captures).
