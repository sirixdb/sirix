# Cold opens spent most of their time admitting revision metadata

- Fix in [IOStorage](../../bundles/sirix-core/src/main/java/io/sirix/io/IOStorage.java).
- A fresh JVM opening a file-channel resource with 100,000 committed revisions spent over 30 seconds in revision cache admission. Later opens with a warm process cache concealed the cost.
- The previous preload put one pending future per revision into the global cache before completing any. With direct maintenance, eviction repeatedly traversed pending entries. A CPU profile attributed most of the opening samples to Caffeine's eviction window. The loader also issued one metadata read per revision.
- Existing format checks establish that records can be read. They did not constrain outstanding requests. The new preload issues contiguous reads of at most 256 records, completing each window before submitting another. A read failure invalidates this resource's partial fill so the warm-cache shortcut cannot hide it.
- Run `./gradlew :sirix-core:test --tests '*RevisionFilePreloadTest'`. Two cases failed against the former preload. The new suite also checks eviction with a cache smaller than one batch. They check work and correctness without timing assertions.
- [Lesson](../LESSONS.md) Bound admission work independently of cache capacity. Verify recovery after a failure beyond the first batch.
