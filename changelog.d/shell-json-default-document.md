---
section: Fixed
---
- **`sirix-shell -f` loads JSON.** `-fType json -f data.json` loads the document and makes it the context item, as
  documented; before, the file was read as XML. For both types `-f` takes a path or a URI, and the database is named
  after the last segment of it. A type other than `xml`, the default, and `json` is refused (QRY-807).
