---
section: Fixed
---
- **The parts of a divided mutation analysis of sirix-core have 150 minutes.** Each part collects the coverage of the whole test selection before it judges a mutant, and three of 43 parts of a large pull request ran out of the 40 minutes of an undivided analysis. A mutant that hangs costs one more pass over every test class that covers its lines, 12 to 13 minutes where nearly all do, and one part of 98 held five of them and ran out of 80 minutes.
