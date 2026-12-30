---
section: Changed
---
- **The checksum of an older page fragment is stored once.** It stands in the fragment that follows it and no longer in
  every new version of the parent page. Stores with 400 small commits become 2.5 to 14.5 % smaller when their versioning
  type stores fragments; every byte of a page is still compared before it is decoded (FMT-228, FMT-249).
