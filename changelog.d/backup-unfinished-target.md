---
section: Fixed
---
- **A backup or restore whose process was killed no longer passes for a complete one (TXN-614).** The
  database settings were the first file of the target, so a half-copied backup restored without an error
  and without the missing resources. They are written last now, and what a killed backup or restore
  leaves behind is refused as "not a SirixDB database directory".
