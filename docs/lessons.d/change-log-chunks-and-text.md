---
kind: row
---
| A count of chunks left the `int` range just below the permitted size, and a codec replaced what is not UTF-8. | Round up with `Math.ceilDiv`, test the calculation at the limit without the bytes, and use `Utf8.encode` and `Utf8.decode` in every codec: `getBytes` and `new String` never fail. | [Chunks and text of the change log](postmortems/change-log-chunks-and-text.md), `ChangeLogTextTest` |
