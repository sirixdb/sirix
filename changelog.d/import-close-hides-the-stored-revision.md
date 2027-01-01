---
section: Fixed
---
- **An import that is stored is not reported as failed (TXN-307).** If the commit succeeded and only the
  close of the write transaction failed, `JsonNewVersion.store`, `jn:import`, `xn:import`, the Java
  importers, the REST requests that change an existing resource and the write tools of the MCP server
  reported an ordinary failure, and a caller who tried again stored the content twice. They now answer
  with the stored revision, and the failure of the close is logged.
