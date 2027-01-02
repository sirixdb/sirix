# FMT-501 complete record images

`DescendantCountGoldenImages` owns handwritten complete record images, including the kind byte.
They combine the unchanged field layouts of FMT-203/204 and `docs/DISK_FORMAT.md` with FMT-501's
unsigned count and omission rule. The codec and native heap are distinct persisted representations.
No expected byte comes from serialization. Literal prefixes and suffixes, together with the six
handwritten count literals, specify the entire image, rather than searching actual output for a field.
An extra fixed byte, a misplaced count, or a zero count stored on a leaf changes the expected image.

All non-document records have key 1 and parent 0; document records have key 0. Links are null (-1),
revisions, names, paths and stored hashes are zero, and child counts are zero. Text payloads are the
uncompressed UTF-8 byte `78` (`x`), booleans are true, and numbers are integer zero. A PATH record
has path kind ELEMENT, one reference and level 1, without a statistics trailer. Counts are raw codec
fixtures, independent of a tree's contents. Dewey IDs are disabled.

The existing delta-key contract maps null to `00` and key 0 relative to key 1 to `02`. Signed metadata
zero is `00`; a one-byte payload length is `02`. Fixed integers are little-endian. The count literals
are `00`, `7f`, `8001`, `ff7f`, `808001`, and `ffffffffffffffff7f` for 0, 127, 128, 16383, 16384 and
2^63-1; counts off inserts no bytes. Stored-hash fields retain their existing representation: codec
hash slots depend on ROLLING, native heap slots remain eight bytes, and JSON_DOCUMENT's codec has
no hash slot. PATH uses its generic codec image in a heap slot.

| Kind | Codec fields before count (after kind) | Codec suffix | Heap offsets before any payload adjustment |
| --- | --- | --- | --- |
| OBJECT | parent, right, left, first, last, previous revision, last revision, child count, optional hash | empty | 0,1,2,3,4,5,6,7,15,16 |
| ARRAY | parent, right, left, first, last, path, previous revision, last revision, child count, optional hash | empty | 0,1,2,3,4,5,6,7,8,16,17 |
| OBJECT_NAMED_OBJECT / ARRAY | parent, right, left, first, last, name, path, previous revision, last revision, optional hash, child count | empty | 0,1,2,3,4,5,6,7,8,9,17,18 |
| ELEMENT | parent, right, left, first, last, path, prefix, local name, URI, previous revision, last revision, child count, optional hash | attribute count 0, namespace count 0 | 0,1,2,3,4,5,6,7,8,9,10,11,19,20,20+count width |
| JSON_DOCUMENT | first child | empty | 0,1,2,3,3+width,4+width,5+width |
| XML_DOCUMENT | first child, optional hash | empty | 0,1,2,3,3+width,4+width,5+width |
| PATH | parent difference, two i32 revisions, four i64 links, i64 child count | three i32 name keys, path key, kind, references (unsigned variable length, FMT-502), i32 level | generic record, no table |

Native document containers retain their fixed per-kind field table. Removing a count makes its
entry zero-width; later offsets move back by the omitted width. Native OBJECT/ARRAY/ELEMENT/fused
containers place the fixed hash before child count. Native document roots store first, last, child
count, descendant count, two revisions, hash. ELEMENT has a two-byte empty attribute/namespace
payload after the count.

All leaf images pin the complete payload and table. Primitive JSON leaves store parent, siblings,
revisions and a value (NULL has no value); fused leaves add name and path. TEXT/COMMENT use the
string payload. ATTRIBUTE/NAMESPACE store parent, path, three name keys and revisions; ATTRIBUTE
adds a string payload and native NAMESPACE retains its eight-byte hash. PROCESSING_INSTRUCTION
retains its structural/name/revision/child-count fields and string payload, with no descendant-count
bytes under any setting; its fixed heap table's count and payload offsets coincide. Leaf images
are identical across legal descendant-count/hash settings.
