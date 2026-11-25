---
section: Removed
---
- **`$create-new` is gone from `jn:store`, `xn:store`, `jn:load` and `xn:load`** (breaking) — these
  functions only ever *add* a resource: a free name is created, a name that is taken is refused with
  `SIRIXDBF0006` and nothing is written. The fourth argument is now the options object
  (`jn:store`/`jn:load`) or the commit message (`xn:store`/`xn:load`, with the commit timestamp
  fifth). A call that still passes the flag is refused with a message naming its replacements —
  while the query is compiled where the argument is written `true()` or `false()`, and before any
  effect where it is a boolean only at run time. **Migration:** drop the argument
  (`jn:store($c,$r,$f,false())` becomes `jn:store($c,$r,$f)`); move an options object one position
  left (`jn:store($c,$r,$f,true(),$options)` becomes `jn:store($c,$r,$f,$options)`); replace a
  resource with `jn:replace-resource`/`xn:replace-resource` and remove one with
  `jn:drop-resource`/`xn:drop-resource`
  ([specification](docs/STORE_LOAD_FUNCTIONS_SPEC.md)).
