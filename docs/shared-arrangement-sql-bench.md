# DbspNet — shared arrangement (SQL optimizer rule)

Host: .NET 10.0.15, 14 cores.

## Arrangement CSE on real SQL — F facts joined to one wide `dim`

Gate for the arrangement-CSE optimizer rule (docs §9.6). The query is a `UNION ALL` of `F` inner joins, each joining a fact table to a shared wide `dim` on the same key. **Unshared** and **Shared** compile on the same structural path with the same codec, differing only in `CompileOptions.ShareArrangements`: when on, the compiler detects `dim` is the right input of ≥2 joins on the same key and builds ONE `Arrange` / `SpineArrange` both joins read, instead of a private right trace each. Output verified identical. Each tick pushes a delta into `dim` and each fact; times are median ns per **Step**, speedup = unshared/shared. State 20,000 keys/table, 1024 keys/tick.

Output equivalence (shared vs unshared) verified on both substrates. 

### Flat substrate

| Fan-out F | Unshared | Shared | Speedup | State unshared | State shared | Heap Δ unshared | Heap Δ shared |
|----------:|---------:|-------:|--------:|---------------:|-------------:|----------------:|--------------:|
|         2 |    1.88 ms |    1.71 ms | 1.10× | 12.2 MiB | 9.8 MiB | 24.9 MiB | 20.1 MiB |
|         4 |    3.76 ms |    3.19 ms | 1.18× | 23.3 MiB | 16.1 MiB | 47.5 MiB | 33.1 MiB |
|         8 |    7.76 ms |    6.18 ms | 1.26× | 45.5 MiB | 28.8 MiB | 92.4 MiB | 58.9 MiB |

### Spine substrate

| Fan-out F | Unshared | Shared | Speedup | State unshared | State shared | Heap Δ unshared | Heap Δ shared |
|----------:|---------:|-------:|--------:|---------------:|-------------:|----------------:|--------------:|
|         2 |    2.73 ms |    2.59 ms | 1.06× | 7.5 MiB | 6.3 MiB | 15.5 MiB | 13.1 MiB |
|         4 |    5.40 ms |    4.92 ms | 1.10× | 13.9 MiB | 10.2 MiB | 28.6 MiB | 21.3 MiB |
|         8 |   11.63 ms |   10.32 ms | 1.13× | 26.7 MiB | 18.2 MiB | 54.7 MiB | 37.7 MiB |

## Verdict

The optimizer rule routes real SQL through a single shared arrangement and the results are identical to the unshared compile (also in `ArrangementSharingTests`). Retained state (a deep walk of operator state) and managed-heap growth fall with fan-out, roughly by the dim copies removed; per-step time improves less, because input encoding, each fact's re-index, the UNION, projection and output build are per-branch and unchanged. Whether it pays on a real program depends on reuse: on ivm-bench batch-1 exact duplicated arrangements are 2.4% of state (docs/research-shared-arrangements-delta-joins.md §5 Phase 0). Off by default; enabling it forces the structural compile path.

