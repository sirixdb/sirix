---
section: Changed
---
- **The pull-request mutation lane accepts proof from an own-process test for a call that ends the
  program.** A mutant that removes `System.exit`, `Runtime.exit` or `Runtime.halt` cannot be covered
  by a test inside the JVM under analysis. It may now have a `killed-out-of-lane` entry that names a
  test running the program in its own process and shows that this test fails without the call
  (CONV-202). Every other uncovered mutant still fails the lane.
