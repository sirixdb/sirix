---
kind: row
---
| A class derived its own memory layouts. The native image interpreted each access through them, at about 990 instructions for every eight bytes of a page checksum, while HotSpot compiled it to one load. | Take the layout of a hot segment access directly from `LE`, without a copy in the class that uses it. Count instructions in the image, because no JVM measurement shows the difference. | [Native checksum layouts](postmortems/2027-01-native-checksum-layout-constants.md), `SegmentLayoutHoldersTest` |
