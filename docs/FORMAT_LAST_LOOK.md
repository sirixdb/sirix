# A last look at the storage format

Work in progress. Base: `0e82d80411`. The reader is `tools/format-reader/`.

## Where the reader's knowledge comes from

The reader was to be written from the specification alone. That holds with one exception, which
limits what the reader proves:

- **Specification and the documents it points to:** superblock, root copies, revision records,
  envelope, reference blocks, HOT pages, checksums, codecs, the frame of a chunked record page.
- **Bytes of stores with known content**, where no document names the layout. Each such place is a
  gap of the specification and is listed below.
- **The Java writer, for the body of a record page.** `PageKind.encodeBody`, `stageEncodedHeap` and
  `writeInlineBody` were read before the reader was finished. Taken from there: the order of the
  sections (with the two sibling columns between the parent and the path column), the four-byte
  length in front of each column, and the ranges cut out of a record. For these the reader is no
  independent witness: an error shared by writer and specification would not show.

No Java reader and no existing test reader was opened before this reader was finished.
