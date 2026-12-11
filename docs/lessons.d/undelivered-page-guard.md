---
kind: row
---
| A cache load or fragment validation threw after taking page guards, leaving frames permanently pinned by nobody. | Transfer guards only with a returned result; release every undelivered guard on failure, even when another release fails. Cross winner/loser retirement, FULL and single-fragment loads, and rejection of either member of a chain; reading the cache mapping alone cannot reveal a leaked pin. | [Load relief and fragment validation](postmortems/cache-load-relief-reentrancy.md), `ShardedPageCacheLoadReliefTest.aLoadThatCannotRetireItsLoserLeavesTheWinnerEvictable`, `NodeStorageEngineReaderTest.completeFragmentRefusalReturnsTheGuardToItsCache` |
