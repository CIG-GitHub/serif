# Serif refactoring plan

Start from feature/rust-construction at ad4fd86. Each numbered change is a
separate PR. Base subsequent work on the preceding merged change or explicitly
stack the branches. Keep public behavior stable and review performance on the
affected paths. Run the full suite and report skipped optional backends.

1. **Deferred tables.** Share internal Table initialization, column caching,
   indexing, metadata access, materialization and snapshot release. Keep file
   checks and row-group pruning in Parquet. Verify cached identity, read-only
   ownership, chained masks, mutation, freeze and footer-only reads.
   - **1B. Table access.** Share row count, shape, names and single-column lookup
     across eager and deferred tables. Check lazy reads, positional errors,
     cache identity and access timings before and after materialization.
2. **Selection.** Move padded gather routing into vector selection. Isolate
   temporal conversion from join semantics. Check native indices, fallback,
   missing lanes, key types, column reuse and join timings.
3. **Storage.** Move row backing selection and logical type metadata into
   vector helpers. Check retained batch rows, repr and row iteration cost.
4. **Parquet.** Separate protocol, metadata, codecs and file access. Share
   footer checks. Decide whether to keep the independent eager reference
   reader after examining interoperability tests. Check corrupt inputs,
   foreign files, round trips and lazy I/O.
5. **Aggregation.** Interpret reductions once for backend eligibility and
   fallback. Preserve callable and block behavior, error timing, output order,
   empty schemas, warnings and overflow. Compare grouped workloads.
6. **Dispatch.** Review remaining backend decisions outside dispatch. Retain
   explicit priority and lazy imports. Test optional dependencies present,
   absent and declining individual operations.
