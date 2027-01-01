---
section: Fixed
---
- A parent page with a slot bitmap that ends in zero bytes, a negative bitmap length, a slot behind the last one or
  more than four references in a four-slot body is refused with a message that names the value. Before, a
  number of references above 127 was read as an empty page
  ([FMT-207](spec/FMT-disk-format.md#fmt-207--strict-reference-decoding)).
