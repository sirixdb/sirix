---
kind: note
---
# Fence ownership follows resource identity

Cache eviction and recovery bookkeeping must not retire safety state. Test an unknown outcome across failed removals, failed moves and restoration, and refuse uncertain staging before recording publication. Retire a fence only after durable removal or database teardown; relocate it with its directory, including when a move is undone.
