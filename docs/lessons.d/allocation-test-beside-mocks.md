---
kind: row
---
| A test counted the bytes of a lookup in the JVM that all tests share. An earlier test had mocked the leaf class, and each call of a leaf method then allocated for the mocking library. | A test of exact allocation belongs in a lane with a clean JVM (CONV-306). When it fails only beside other tests, record what is allocated before looking at the code under test. Count the calls of a class on a hot path with a method trace and not with a static mock, which rewrites the class for the whole process. | [Allocation test beside mocks](postmortems/allocation-test-beside-mocks.md), `ChangeLogLookupAllocationBudgetTest`, `ProjectionOrderLabelAllocationTest` |
