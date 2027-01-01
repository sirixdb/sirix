---
section: Fixed
---
- **Index creation with the document alone works.** `create-path-index($doc)` covers all paths,
  `create-name-index($doc)` all names and `create-cas-index($doc)` all paths with the type `xs:string`, in `xn:` and in
  `jn:`. The form was declared and documented but refused with "No valid arguments specified!".
  `jn:scan-name-index` accepts `()` for the names, as declared, and then answers every name (QRY-808).
