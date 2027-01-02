---
section: Fixed
---
- **An import writes its pages once.** An import that writes to the data file while it reads wrote a page as soon
  as it had room for no more, although the next record changed the page again: the page opened last, the one
  before it, and the page of the root element or array every time. The first copies stayed in the file as space
  nobody can use. 200 MB of JSON took 220 MB in the file and take 162 MB now. Such pages now wait until they
  are complete ([TXN-701](spec/TXN-transactions-durability.md#txn-701--async-flush-semantics),
  [write-up](docs/postmortems/2027-01-import-wrote-pages-twice.md)). The number of pages an import holds in
  memory stays as it was, and so does the format.
