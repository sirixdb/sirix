# Stored bytes of HOT leaf pages

`HotLeafCensus.java` counts every HOT leaf page (kind 12) of a closed store and splits its bytes by
index kind and lane. It parses the frames itself and shares no code with the engine; it stops when
the lanes of a leaf do not add up to its frame. `HotLeafStores.java` builds two stores beside SH1:
a JSON order log with times of day (half whole seconds, half milliseconds) and an XML catalogue.
Both are seeded, so a build writes the same bytes twice.

The counts are sizes of these three data sets. They are not timings and promise nothing for others.

```bash
# SH1: see ../bitemporal/README.md for the event stream and the load
java --source 25 HotLeafCensus.java /var/tmp/sirix-bitemporal/t100k/sirix

# <classpath>: runtime classpath of sirix-query, with the JVM flags of bitemporalSirixLoad
java <flags> -cp <classpath> --source 25 HotLeafStores.java json /var/tmp/hotleaf/json 100000 20
java <flags> -cp <classpath> --source 25 HotLeafStores.java xml /var/tmp/hotleaf/xml 100000 20
java --source 25 HotLeafCensus.java /var/tmp/hotleaf/json /var/tmp/hotleaf/xml
```

## Before the lanes (24 December 2026, main at `e3fb06d9a`)

Bytes over all revisions, u16 directory with length-prefixed slots. SH1 is tier `t100k`, 25 commits;
the other two stores have 100,000 records and 21 commits.

| Lane | SH1 CAS | SH1 VALIDTIME | SH1 PROJECTION | SH1 CHANGE_LOG | JSON CAS | JSON VALIDTIME | XML CAS |
|---|---:|---:|---:|---:|---:|---:|---:|
| header | 269,491 | 79,936 | 126,541 | 176,236 | 359,811 | 61,889 | 123,004 |
| prefix | 283,706 | 48,804 | 36,871 | 68,847 | 393,644 | 43,315 | 99,449 |
| directory | 3,669,006 | 747,356 | 1,801,730 | 2,825,418 | 4,978,302 | 727,208 | 1,882,332 |
| key lengths | 3,669,006 | 747,356 | 1,801,730 | 2,825,418 | 4,978,302 | 727,208 | 1,882,332 |
| keys | 15,908,267 | 4,066,569 | 1,842,548 | 8,460,209 | 29,700,383 | 2,772,083 | 10,391,813 |
| value lengths | 3,669,006 | 747,356 | 1,801,730 | 2,825,418 | 4,978,302 | 727,208 | 1,882,332 |
| posting tag and count | 3,563,228 | 604,554 | 0 | 0 | 4,975,602 | 726,628 | 1,882,332 |
| posting ordinals | 26,710,920 | 16,104,024 | 0 | 0 | 21,130,680 | 2,908,368 | 7,596,632 |
| other values | 631,731 | 214,655 | 6,684,212 | 37,404,260 | 1,367,294 | 2,670 | 0 |
| side references | 170,669 | 171,721 | 620,429 | 0 | 3,092 | 5,029 | 0 |
| **leaf bytes** | **58,545,030** | **23,532,331** | **14,715,791** | **54,585,806** | **72,865,412** | **8,701,606** | **25,740,226** |
| entries | 1,834,503 | 373,678 | 900,865 | 1,412,709 | 2,489,151 | 363,604 | 941,166 |
| leaves | 13,532 | 4,011 | 6,378 | 8,828 | 18,299 | 3,096 | 6,243 |

Data files in total: SH1 473,686,016 bytes, JSON 109,445,120, XML 33,947,648. PATH and NAME leaves
are almost entirely folded Roaring payloads (JSON 3,761,875 and 3,356,543 bytes; XML 1,216,494 and
1,166,657). SH1 also stores 111,631,280 bytes of TEMPORAL_AGGREGATE leaves, 107,058,130 of them
opaque values.
