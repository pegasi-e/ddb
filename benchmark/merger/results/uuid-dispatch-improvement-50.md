# Consolidated ART lookup dispatch: 50-iteration comparisons

Consolidated node dispatch with the original early key-byte load produced a modest improvement in the UUID workload: median append-and-merge time **488.06 ms → 478.91 ms** (**1.88% lower**, excluding commit). The combined ART lookup/conflict region averaged **241.36 ms → 230.18 ms** (**4.63% lower**) in separate profiles. Tail latency was mixed: final control p99 increased **10.03%**.

## Implementation

`ARTOperator::Lookup` now checks gates and uses one node-type switch for terminal leaves, prefixes, and Node4/16/48/256 child access. Internal-node cases call the existing typed child routines directly, avoiding the second classification inside `GetChildInternal`. The current node remains a reference, preserving returned pointer identity. Each internal case reads its key byte before resolving the node buffer, matching the order observed in the original Release assembly.

The existing mutable `Node::Ref<NodeT>` calls and buffer dirty flags are preserved. Child routines still use their existing safe-access defaults, missing-child behavior, and corruption checks. Invalid node types retain the same diagnostic text. All five leaf representations, gates, and empty roots retain their termination behavior.

The prefix comparator and everything from `LookupInLeaf` onward are byte-for-byte unchanged from the round's saved baseline. New production changes are confined to `art_operator.hpp`, including two needed type-header includes. Implementation and test changes are enclosed in `// start Anybase changes` / `// end Anybase changes`.

## Assembly and experiments

The original Release ARM64 `Lookup` calls `GetChildInternal`, which repeats the type classification. The final assembly no longer calls that generic helper from `Lookup`; it resolves each typed node directly. The generic helper remains available for other callers. Node4, Node16, and Node48 child routines may remain out of line; there is no forced inlining. Allocator selection already resolved to constant offsets before this change and is not counted as a new optimization.

The first consolidated implementation loaded the key byte after node-buffer resolution. Its first 50-iteration control showed **496.08 ms → 489.09 ms** median append time (**1.41% lower**), while its ART profile was essentially flat (**241.36 ms → 240.86 ms**, **0.21% lower**). A reverse-order control pair measured the candidate first, then the baseline: **482.61 ms candidate versus 488.06 ms baseline** (**1.12% lower**). Those small differences justified checking the changed instruction ordering.

The retained implementation explicitly materializes the key byte before resolving the buffer. Assembly confirms that ordering. Its separate control/profile results are below. These runs do not isolate a causal speedup for the key load alone: runtime variation remains present.

`Lookup` machine-code size grows from **544 bytes** before consolidation, through **844 bytes** for the initial candidate, to **856 bytes** for the retained version. The larger function footprint is a tradeoff; no buffer-cache, locking, prefetch, or interleaved-traversal changes were made.

## Retained implementation: profiling-disabled controls

Each run performs 50 iterations with 2,500,000 initial rows, one exact-sized 625,000-row update batch per iteration, newly sampled unique existing UUID keys (25%), eight randomized payload columns, seed 20261021, one worker, disk storage, and checkpoint threshold 1 TB. No warmups or outliers are excluded.

The primary baseline below is the fresh reverse-order baseline control (`build/merger-dispatch-before-control-repeat-50`), followed by the retained implementation's control (`build/merger-dispatch-early-byte-control-50`). Both are archived under the standard before/after control artifact names. The initial controls and candidate are also retained, not discarded.

| Append + merge, excluding commit | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Median | 488.06 | 478.91 | 1.88% |
| Mean | 491.39 | 485.02 | 1.30% |
| p95 | 523.70 | 514.13 | 1.83% |
| p99 | 530.86 | 584.13 | -10.03% |

The observed median saving is **9.16 ms**, and mean saving **6.37 ms**. p95 improves, but p99 regresses. Differences across fresh baseline runs are themselves material (initial median 496.08 ms, repeated median 488.06 ms), so these observations do not establish a guaranteed speedup or uniform tail improvement. External append includes buffering and automatic merge, and excludes generation and commit.

## Retained implementation: separate profiles

The baseline profile was collected before either implementation change; the final profile uses the retained early-byte-load version. Each has 50 iterations. Internal flush excludes buffering, profile emission, and explicit commit.

| Metric | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Mean ART lookup/conflict region | 241.36 | 230.18 | 4.63% |
| Median ART lookup/conflict region | 236.24 | 228.74 | 3.18% |
| Mean internal flush | 495.87 | 480.33 | 3.13% |
| Median internal flush | 487.88 | 479.40 | 1.74% |

The ART region saves **11.18 ms on average** and remains **47.92%** of internal flush. It includes traversal, leaf verification, and recording, so this is not an isolated dispatch timer. Whole-flush mean saving is **15.54 ms**; control/profile runs are independent and other phases also vary.

## Validation

- All **eight** complete benchmark runs performed 50 iterations and verified all **22,500,000 final cells** per run. All original measurements and repeat controls are archived.
- A new direct ART lookup regression passed **1,370 assertions** on the original implementation. It covers all four internal node types and all 256 child bytes, nontrivial byte-to-slot mappings, missing children, terminal pointer identity for all five leaf types, gate termination including unexpected underlying metadata, empty roots, invalid-type diagnostics, and preserved empty-child corruption behavior.
- Rebuilt final runner passed **10,010 assertions in 11 Merger cases**, plus **651 assertions in 19 selected existing SQL cases**: **10,661 assertions in 30 cases** total. Existing tests cover string-prefix boundaries and embedded NULs, UUID and VARCHAR indexes, compound keys, long prefixes, restart/storage, legacy transformation, leaf variants, transactions, duplicate inputs, constraint targets, foreign keys, and rollback. This is targeted validation, not the full suite.
- Every profile reconciles exclusive times with the entire internal flush within rounding. All retain 1,221 groups, 2,500,608 selection slots, 1,221 group sorts, zero actual segment sorts, and 19,536 segment-sort fast paths.
- All three baseline runs share a library hash; all three initial-candidate runs share a hash; the retained candidate's control/profile share a hash. The currently tested library/source hashes match the retained measured candidate. Fingerprinted engine sources differ only for `art_operator.hpp`.
- `git diff --check` passed.

## Artifacts and reproduction

- [Final round-only dispatch patch](uuid-dispatch-improvement-50.dispatch.diff), [new tests](uuid-dispatch-improvement-50.tests.diff)
- [All comparisons and run mappings](uuid-dispatch-improvement-50.comparison.json)
- [Baseline assembly](uuid-dispatch-before.assembly.txt), [initial candidate assembly](uuid-dispatch-initial.assembly.txt), [retained assembly](uuid-dispatch-after.assembly.txt)
- [Baseline control metadata](uuid-dispatch-before-control-50.metadata.json), [retained control metadata](uuid-dispatch-after-control-50.metadata.json)
- [Baseline profile phases](uuid-dispatch-before-profile-50.phases.summary.json), [retained profile phases](uuid-dispatch-after-profile-50.phases.summary.json)
- [Initial candidate patch](uuid-dispatch-initial.dispatch.diff), [initial profile phases](uuid-dispatch-initial-after-profile-50.phases.summary.json)
- [Original-engine direct tests](uuid-dispatch-improvement-50.before-tests.log), [final Merger tests](uuid-dispatch-improvement-50.merger-tests.log), [selected SQL tests](uuid-dispatch-improvement-50.sql-tests.log)

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-dispatch-control-repeat
python3 benchmark/merger/run_uuid.py --iterations 50 --profile --output build/merger-dispatch-profile-repeat
build/release/test/unittest '[merger]'
```
