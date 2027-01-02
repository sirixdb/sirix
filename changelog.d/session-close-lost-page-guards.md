---
section: Fixed
---
- **Closing a resource session while another thread still reads in it no longer harms other readers.**
  Such a close could take the page away from a reader of another session, which then answered from other
  data, and it could keep pages in memory until the process ended. The answer of a read that runs while
  its own session is closed is still not to be used
  ([write-up](docs/postmortems/session-close-lost-page-guards.md)).
