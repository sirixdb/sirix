---
section: Changed
---
- **Settings files and index catalogues end with a checksum.** `ressetting.obj`, `dbsetting.obj` and
  `indexes/<revision>.xml` hold an XXH3-64 of everything before it, and a file whose checksum is missing or
  wrong is refused with its name. A flipped bit there could change the restore window, a valid-time path or an
  index definition without a message. A settings file that was edited by hand is refused too; use the
  API to change a setting. The files are UTF-8 on every machine (CONF-114).
