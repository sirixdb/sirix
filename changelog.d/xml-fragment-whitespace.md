Whitespace-only XML fragment text is preserved inside elements for first-child and sibling
insertions and reader replacements. Whole-document markup whitespace, document-node destinations
and explicit `dropWhitespaceOnlyText` filtering retain their existing behavior (JAPI-318).

XML content inserted before a text keeps its source order in all insertion directions and query
parser entry points. Only a following text holds back automatic publication until normalization;
other insertions keep their automatic commit cadence (JAPI-315). Storage-only epochs bound the live
intent log on FILE_CHANNEL and MEMORY_MAPPED except in KEEP_OPEN_ASYNC_COMMIT; async-flush has its
own threshold. Without storage epochs, protected content can retain memory proportional to its size.
Parser-based node edits retain whitespace at both ends of text through the shared build boundary.
