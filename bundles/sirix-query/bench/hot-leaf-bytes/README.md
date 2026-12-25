# Stored bytes of HOT leaf pages

`HotLeafCensus.java` counts every HOT leaf page (kind 12) of a closed store and splits its bytes by
index kind and lane. It parses the frames itself and shares no code with the engine; it stops when
the lanes of a leaf do not add up to its frame. It reads the present leaf form only; the census of the
former slots is in the history of this file. `HotLeafStores.java` builds two stores beside SH1:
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

## Before the lanes (24 December 2026, main at `e3fb06d68`)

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

## With sections (24 December 2026)

The same stores built with the sections of
[FMT-233 to FMT-235](../../../../spec/FMT-disk-format.md#fmt-233--hot-leaf-sections). A length lane
holds the span column and, for postings, the entry numbers and ends of the values carried as bytes.

| Lane | SH1 CAS | SH1 VALIDTIME | SH1 PROJECTION | SH1 CHANGE_LOG | JSON CAS | JSON VALIDTIME | XML CAS |
|---|---:|---:|---:|---:|---:|---:|---:|
| header | 228,895 | 67,903 | 107,407 | 149,752 | 304,914 | 52,601 | 104,275 |
| prefix | 283,706 | 48,804 | 36,871 | 68,847 | 393,644 | 43,315 | 99,449 |
| key section start | 270,674 | 87,066 | 40,242 | 96,760 | 387,522 | 48,080 | 117,290 |
| key lengths | 234,014 | 81,637 | 0 | 0 | 895,958 | 708 | 184,667 |
| keys | 5,086,626 | 1,288,888 | 1,326,774 | 7,495,235 | 22,319,483 | 1,214,061 | 5,457,488 |
| value section start | 108,256 | 32,088 | 25,512 | 35,312 | 146,392 | 24,768 | 49,944 |
| value lengths | 1,623,618 | 476,018 | 837,219 | 2,014,461 | 946,050 | 11,970 | 182,467 |
| posting ordinals | 6,555,010 | 4,021,554 | 0 | 0 | 5,127,512 | 687,456 | 1,839,633 |
| other values | 584,735 | 149,459 | 6,684,212 | 37,404,260 | 1,366,534 | 2,499 | 0 |
| side references | 170,669 | 171,721 | 620,429 | 0 | 3,092 | 5,029 | 0 |
| **leaf bytes** | **15,146,203** | **6,425,138** | **9,678,666** | **47,264,627** | **31,891,101** | **2,090,487** | **8,035,213** |
| part of the bytes before | 25.9 % | 27.3 % | 65.8 % | 86.6 % | 43.8 % | 24.0 % | 31.2 % |
| entries | 1,834,503 | 373,678 | 900,865 | 1,412,709 | 2,489,151 | 363,604 | 941,166 |
| leaves | 13,532 | 4,011 | 6,378 | 8,828 | 18,299 | 3,096 | 6,243 |
| of them with bit columns | 13,489 | 3,888 | 5,997 | 6,657 | 14,328 | 2,961 | 5,040 |

Data files in total: SH1 389,799,936 bytes (82.3 % of before), JSON 59,113,472 (54.0 %), XML
17,170,432 (50.6 %). Files grow in steps of 8 MiB. PATH and NAME leaves keep their folded payloads
and their size (JSON 3,759,181 and 3,354,023 bytes; XML 1,215,956 and 1,166,161). TEMPORAL_AGGREGATE
leaves of SH1 take 108,096,660 bytes. Both SH1 loads wrote the same number of leaves and entries here;
another load of the same events wrote 9,537 leaves of the change log instead of 8,828, so compare
its bytes only between loads with equal counts.

## One small change per commit

A store of 100,000 records, then 20 commits that insert one record each (last argument of
`HotLeafStores`). Bytes of leaf pages per commit, the mean of the 20:

```bash
java <flags> -cp <classpath> --source 25 HotLeafStores.java json /var/tmp/hotleaf/json-1 100000 20 1
```

| Index | JSON before | JSON after | XML before | XML after | Leaves per commit, JSON / XML |
|---|---:|---:|---:|---:|---:|
| CAS | 16,771 | 13,376 | 1,302 | 362 | 8.15 / 2 |
| VALIDTIME | 3,082 | 1,017 | none | none | 3 / none |
| PROJECTION | 38,351 | 36,140 | none | none | 7.05 / none |
| PATH | 165,400 | 165,419 | 39,728 | 39,742 | 8 / 3 |
| NAME | 165,367 | 165,386 | 39,713 | 39,727 | 8 / 3 |

The number of leaves written does not change. A sparse leaf with one folded bitmap grows by a few
bytes: the start of a value section is fixed, whatever the number of its entries.
