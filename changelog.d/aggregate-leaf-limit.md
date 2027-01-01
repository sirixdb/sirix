---
section: Changed
---
- **A leaf of a temporal aggregate tree holds up to five chunks.** The writer split a leaf at 4,128 bytes
  of slots, two chunks. Over a long history the trees then held many leaves of one or two slots under
  high roots, and the publication of one changed record took up to 5 % more instructions than before
  the compact form. With 10,320 bytes it takes 2 % to 15 % fewer after 200 to 10,000 publications and
  makes 5 % to 18 % fewer read calls, and the store grows by 1 % more for each commit than with two
  chunks. The limit is a rule of the writer; stores written with another limit are read as before
  ([FMT-604](spec/FMT-disk-format.md#fmt-604--aggregate-part-chunks-limits-and-refusals)).
