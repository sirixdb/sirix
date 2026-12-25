---
section: Fixed
---
- **A pull request touching a bundle outside the build no longer fails the mutation job.** A
  changed source under a bundle that `settings.gradle` does not include, such as
  `bundles/sirix-gui` or `bundles/sirix-distributed`, is listed as not built, not mutated, in the
  job summary and the lane's JSON files. A built bundle the lane does not know, and a
  `settings.gradle` it cannot read, still fail the job.
