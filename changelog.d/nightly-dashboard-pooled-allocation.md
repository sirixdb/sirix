---
section: Changed
---
- The nightly benchmark dashboard no longer looks frozen. On GitHub-hosted runners allocation per
  operation is judged as one series per benchmark over every CPU class GitHub hands out, so each chart
  gains a point every night; CPU time is shown per CPU class as information, and hosted wall-clock
  charts are gone. A night whose publication fell into the reserved weekday window is no longer lost:
  later runs and a new deferred-publication workflow merge it from the run's artifact and publish it
  within the day, and the deferral shows as a warning on the run. A late scheduled run is named by the
  night it was scheduled for. After each publish the nightly asks sirixdb.github.io to redeploy
  sirix.io/dashboard, when the `SIRIXDB_IO_DISPATCH_TOKEN` secret is set.
