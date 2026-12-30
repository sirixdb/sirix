---
kind: note
---
# Fence ownership follows resource identity

Cache eviction and recovery bookkeeping must not retire safety state. Test an unknown outcome across failed removals, failed moves and restoration, and refuse uncertain staging before recording publication. Retire a fence only after durable removal or database teardown; relocate it with its directory, including when a move is undone. Safety state must also hold what it protects: a fence that only refuses writes lets the next session read the uncertain answer from the files. Test it with every session closed.

A call that commits to something it removes itself has to turn an unknown outcome into an ordinary failure. An import passed on the report about its own temporary database and told the caller to resolve an outcome in a place that no longer existed. Find such calls by failing every durability barrier of the whole call, not of the commit alone, and require that the report names what the caller asked for. Look again after each merge: a call that learned elsewhere to remove what it made is a new one of them.

A check that only matters after a failure still runs on every healthy call. Opening a resource built several paths to ask for a fence that did not exist; correctness tests cannot see that. Count the work of the healthy path against main when a safety check is added, and let one number answer the common case.
