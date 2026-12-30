# Model checking: readers against the removal of pages from memory

- [modeling-brief.md](modeling-brief.md): scenarios, properties and the requirements they state
- [spec/](spec): seven TLA+ models with their TLC configurations
- [run_tlc.sh](run_tlc.sh): checks configurations and removes TLC's state files

```bash
export TLA_TOOLS=/path/with/tla2tools.jar-and-CommunityModules-deps.jar
docs/model-checking/reader-page-safety/run_tlc.sh MC_stamp MC_hunt_cache_sweep
```

A configuration `MC_hunt_*` is expected to end with a violation: it shows a fault of the code. A
configuration `MC_*_live` checks progress. `MC_slots_never` must be violated: it shows that the
premise of `Progress` is reached.
