---
section: Changed
---
- **A load refuses text that is not JSON.** `jn:store`, file loads and partitioned loads read leniently: they stored
  `NaN`, `01`, a bare word, and numbers of 1,024 chars and more (or a 1 with about 65 zeros) as strings. All of these
  are refused now, with the line and column, as `jn:load` of a URI refused them before. Also refused are comments,
  single quotes and names without quotes (TXN-921).
- **`jn:load` takes a member name of any length.** A name of more than 50,000 chars, which `jn:store` and an insert
  stored, was refused by the loader's parser.
