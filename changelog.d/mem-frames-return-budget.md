---
section: Changed
---
- **Page frames give their memory back across size classes** — memory freed by evicting pages of
  one size class can now be used by another without a restart. When a reservation is refused, the
  allocator returns recycled frames of other classes to the OS in 2 MiB batches (Linux
  `MADV_DONTNEED`, macOS `MADV_FREE_REUSABLE`, Windows `MEM_RESET`) and refunds their budget before
  it asks the caches to evict; same-class reuse and optimistic reads are unchanged. Each size class
  now reserves address space for the whole frame budget. `FrameSlotAllocator.PressureListener`
  receives the requesting class, the shortfall kind (bytes or slot) and its amount, and a slot
  shortfall evicts only pages that can recycle a frame of that class
  ([MEM step 1](spec/MEM-memory-pool.md#requirements--step-1-frames-return-budget-across-classes)).
