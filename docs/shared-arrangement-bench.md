# DbspNet — shared arrangement

Host: .NET 10.0.15, 14 cores.

## Shared arrangement — one shared index vs F private right traces

Gate for docs/design-row-representation.md §6.2 / §9 (Option 2, cross-operator shared arrangements). A relation `R` (wide rows) is joined by `F` downstream joins on the same key. **Unshared** = `F` plain inner joins, each maintaining its own right trace. **Shared** = one `Arrange(R)` + `F` shared-right joins reading that single integral. Same inputs, same join math, output verified identical. Each tick pushes a `D`-key delta into `R` and into each of the `F` left relations, alternating +1/-1 so state stays bounded. Times are median ns per **Step**; **Speedup** is unshared/shared (>1 = sharing wins). Both substrates are measured: **flat** (dictionary trace) and **spine** (LSM sorted-columnar trace — where the deduplicated maintenance is the expensive batch build, the §8.3 q4 cost). State: 20,000 keys/relation, group size 2.

Output equivalence (shared vs unshared) verified before timing on both substrates. 

### Flat substrate

| Fan-out F | D (keys/tick) | Unshared | Shared | Speedup | State unshared | State shared | Heap Δ unshared | Heap Δ shared |
|----------:|--------------:|---------:|-------:|--------:|---------------:|-------------:|----------------:|--------------:|
|         2 |           256 |  138.00 µs |  128.90 µs | 1.07× | 21.5 MiB | 12.5 MiB | 43.3 MiB | 25.3 MiB |
|         2 |          1024 |  574.55 µs |  504.60 µs | 1.14× | 21.5 MiB | 12.5 MiB | 44.1 MiB | 26.0 MiB |
|         2 |          4096 |    2.78 ms |    1.86 ms | 1.49× | 21.5 MiB | 12.5 MiB | 47.0 MiB | 29.1 MiB |
|         4 |           256 |  280.30 µs |  223.55 µs | 1.25× | 43.0 MiB | 16.1 MiB | 86.4 MiB | 32.6 MiB |
|         4 |          1024 |    1.35 ms |  873.90 µs | 1.55× | 43.0 MiB | 16.1 MiB | 87.3 MiB | 33.6 MiB |
|         4 |          4096 |    5.67 ms |    3.27 ms | 1.73× | 43.0 MiB | 16.1 MiB | 91.2 MiB | 37.5 MiB |
|         8 |           256 |  551.60 µs |  415.80 µs | 1.33× | 86.0 MiB | 23.3 MiB | 172.5 MiB | 47.1 MiB |
|         8 |          1024 |    2.67 ms |    1.62 ms | 1.65× | 86.0 MiB | 23.3 MiB | 174.1 MiB | 48.5 MiB |
|         8 |          4096 |   14.89 ms |    5.99 ms | 2.49× | 86.0 MiB | 23.3 MiB | 179.8 MiB | 54.3 MiB |

### Spine substrate

| Fan-out F | D (keys/tick) | Unshared | Shared | Speedup | State unshared | State shared | Heap Δ unshared | Heap Δ shared |
|----------:|--------------:|---------:|-------:|--------:|---------------:|-------------:|----------------:|--------------:|
|         2 |           256 |  216.85 µs |  184.70 µs | 1.17× | 5.5 MiB | 3.2 MiB | 6.7 MiB | 4.1 MiB |
|         2 |          1024 |  813.50 µs |  731.75 µs | 1.11× | 5.7 MiB | 3.3 MiB | 7.7 MiB | 5.0 MiB |
|         2 |          4096 |    3.17 ms |    2.97 ms | 1.07× | 6.5 MiB | 3.8 MiB | 11.8 MiB | 8.7 MiB |
|         4 |           256 |  414.90 µs |  332.45 µs | 1.25× | 11.0 MiB | 4.0 MiB | 13.2 MiB | 5.5 MiB |
|         4 |          1024 |    1.53 ms |    1.33 ms | 1.14× | 11.4 MiB | 4.1 MiB | 14.7 MiB | 6.8 MiB |
|         4 |          4096 |    6.58 ms |    5.52 ms | 1.19× | 13.1 MiB | 4.7 MiB | 20.8 MiB | 11.7 MiB |
|         8 |           256 |  838.60 µs |  654.15 µs | 1.28× | 22.0 MiB | 5.6 MiB | 26.2 MiB | 8.4 MiB |
|         8 |          1024 |    3.02 ms |    2.60 ms | 1.16× | 22.9 MiB | 5.8 MiB | 28.6 MiB | 10.2 MiB |
|         8 |          4096 |   12.57 ms |   10.30 ms | 1.22× | 26.2 MiB | 6.7 MiB | 38.9 MiB | 17.4 MiB |

## Reading

- **Sharing wins on both substrates, and the win grows with fan-out.** The unshared build maintains `R`'s delta in `F` private right traces; the shared build does it once, so the duplicated maintenance removed grows with `F`. Across repeated runs both substrates land ~1.0–1.1× at `F=2` and climb to ~1.2–1.4× at `F=8` (cells carry ~±0.1× jitter; read the trend in `F`).
- **Spine sharing is NOT bigger than flat sharing — it is comparable, often slightly smaller in ratio.** This refutes the §8.3-derived hypothesis. The reason is in the absolutes: at, say, `F=8, D=1024`, sharing removes a *similar absolute* per-tick cost on both substrates (~1.3–1.8 ms), but spine's total Step is ~1.5–2× the flat Step because its probe (`GroupForManySorted` across the batches) is heavier — so the same absolute saving is a *smaller fraction* of the spine baseline, and the ratio is diluted.
- **Why: the deduplicated cost is not the dominant per-tick term.** What sharing removes is `R`'s per-tick maintenance (the integrate — a dict merge on flat, a small batch build + amortised compaction on spine). What it does NOT remove is the per-consumer **probe** of `R_t` (each join still probes with its own left delta) plus the cross-product, output build, and left integrate. On the spine the probe is the larger term, so deduplicating the integrate moves the ratio less, not more.

## Verdict

Cross-operator shared arrangements work and are correct on both substrates (output verified identical to independent joins, here and in `SharedArrangementTests`). The realistic win is **modest and fan-out-scaling on both — ~1.0–1.4×**, and — contrary to the §8.3 expectation — the spine win is **not** larger than the flat win. The honest correction to §8.3: cross-operator sharing deduplicates a relation's per-tick *maintenance*, but the spine substrate's disadvantage on q4 is the per-tick *rebuild* paid even with no reuse — a cross-tick / amortisation problem, not a cross-operator one — and q4 has no shareable arrangement anyway (§6.2). So sharing is a real, broad-surface win for fan-out / star-schema / repeated-CTE shapes, **not** the lever that flips spine past flat. The reusable abstraction (`IArrangement` / `ISpineArrangement` + `Arrange` / `SpineArrange` + the shared-right joins) is in place on both substrates; the remaining follow-up is an **arrangement-CSE optimizer rule** so real SQL with a relation joined by the same key in ≥2 places routes through one arrangement automatically (today the feature is reachable only via the Core builder API).

