---
section: Fixed
---
- **The native `sirix-rest-api` no longer contains paths of the machine that built it.** It held the
  locations of the sirix and GraalVM jars. Its log output is unchanged. CI searches the built server.
