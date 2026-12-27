---
kind: row
---
| A restore window above 256 was accepted, but a page can name only 255 older fragments, so commits failed once a page had that many. | Compare a setting's largest accepted value with the width of the stored field it controls, and test one value above that limit. Size a buffer by what is there, not by a setting. | [Restore window above 256](postmortems/2026-12-25-restore-window-above-256.md), `RestoreWindowConformanceTest` |
