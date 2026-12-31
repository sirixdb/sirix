---
section: Changed
---
- **On-disk format change: the references to overflow pages, which hold large values, are shorter.** A record page or a
  node-history page stores the place of each overflow page as a frame number in the smallest width that fits all of
  the page, instead of eight bytes, and its checksum as a CRC32C in four bytes, hash form 4, instead of an XXH3-64 in
  eight. Every other page keeps XXH3-64. The price: random damage of an overflow page goes unnoticed with a chance of
  about 1 in 4.3 billion; any burst of up to 32 bits is always found. There is one format: hash form 1 is refused, and a
  store written before this change is not readable
  ([FMT-249](spec/FMT-disk-format.md#fmt-249--which-references-carry-a-checksum)).
