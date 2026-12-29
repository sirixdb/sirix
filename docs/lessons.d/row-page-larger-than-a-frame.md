---
kind: row
---
| Row pages took their memory from the allocator as slotted pages do. Above 256 KiB that memory belongs to the thread that asked, and a row page can get larger by its fragments, by the room for its table and by texts that are written out. Another thread then could not read a page of the shared cache. | What is put into a shared cache is tested with a second thread that reads it and gives it back, at the largest size it can have. A limit of an allocator is compared with the largest request, not with the usual one. | [Large row page and one thread](postmortems/row-page-larger-than-a-frame.md), `LargeRowPageConformanceTest` |
