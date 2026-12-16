---
section: Changed
---
- **The diff-annotated read reports exact sizes on every resource that stores descendant counts** —
  `GET /:database/:resource?diffAgainst=...` decided by the hash kind whether `size`, `oldSize`,
  `descs` and `mods` are exact, so a default resource (no hashes, counts stored) still reported
  lower bounds with `exact: false`. It now reads the resource's `descendantCounts` setting: exact
  sizes with `exact: true` whenever counts are stored, hashed or not, and lower bounds only on a
  resource created with `descendantCounts` false. The envelope's `hashed` flag is unchanged.
