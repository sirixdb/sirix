---
section: Fixed
---
- **A write could keep a page the cache had just evicted** — eviction takes a page's mapping out
  first and frees its memory a moment later, and in between the page was no longer in the cache but
  not yet marked dead. A copy-on-write asking the cache to make that page private could not tell
  that apart from being handed the page, so it kept one whose memory the eviction then released
  underneath the uncommitted transaction that now owned it. A page eviction has detached is marked
  dead before any other thread can see it leave the cache
  ([write-up](docs/postmortems/detached-page-orphan-handoff.md)).
