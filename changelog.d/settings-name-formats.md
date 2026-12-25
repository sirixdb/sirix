---
section: Changed
---
- **Settings files name formats, not Java classes, and hold no place of the store.** The byte handlers of a
  resource are stored as `deflate`, `lz4` or `encryptor` and its record form as `default`; the reader loads no
  class because of a name in a file. An encrypted resource finds its key in its own directory, so an
  encrypted database can be moved, copied or restored to another place. An encryptor that was given the
  directory of another resource still keeps that directory. `dbsetting.obj` no longer holds the path of the
  database. A record serializer or byte handler without a format name is refused when a resource is created.
  Development stores written before have to be exported and imported (CONF-113).
