Whitespace-only XML fragment text is preserved inside elements for first-child and sibling
insertions and reader replacements. Whole-document markup whitespace, document-node destinations
and explicit `dropWhitespaceOnlyText` filtering retain their existing behavior (JAPI-318).
