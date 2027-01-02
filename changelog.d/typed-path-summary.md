---
section: Changed
---
- **`GET /{database}/{resource}/pathSummary` returns typed rows and the revision they belong to.** The
  response is now `{"revision":N,"pathSummary":[…]}`. Each row keeps `nodeKey`, `path`, `references`
  and `level` and adds `segments`, the root-to-leaf steps with their kind and decoded name, so a member
  named `a/b` or `[]` is no longer confused with a path. Names with control characters no longer make
  the response invalid JSON. `references` can exceed 32 bits, and the schema says so. `revision` must be one value of digits, also when the resource stores no
  path summary: a repeated, signed or too large revision, and one above the head, is a 400; an absent
  database or resource is a 404 instead of a 500, a pruned revision a 410. The answer is JSON whatever
  `Accept` names. The route stays experimental. **Clients must follow:** the
  [web GUI](https://github.com/sirixdb/sirixdb-web-gui) and any own client of the route should take
  identity, parentage and generated expressions from `segments` instead of parsing `path`, read the
  served revision from the envelope, and handle 400, 404 and 410. The clients in this repository do not
  call the route
  ([REST-501 to REST-504](spec/REST-api.md#rest-501--path-summary-request-and-revision-selection)).
