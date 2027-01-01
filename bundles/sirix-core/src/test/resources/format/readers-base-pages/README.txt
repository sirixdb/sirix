These 17 page images were serialized by unchanged 7cd676bcd engine classes,
captured before implementation changes and placed first on the runtime classpath.
Filenames are the decimal page-kind ID; gaps 7 and 14 are intentionally unassigned.
The normal resource builder defaults apply. The revision-root timestamp is zero.
Record page 1 holds raw bytes c8 0c 22 at slot 7, under directory sentinel 0.
This proves transport of a future full-byte kind above 63; kind 200 is unassigned
and still refuses if interpreted as a node by the current record serializer.
Overflow page 9 holds 01 02 03. HOT leaf 12 is an empty projection leaf.
Its image was shortened by hand to the layout of FMT-211, which has no used-size field:
the last four bytes, all zero, were removed. No writer produced the shortened image.
HOT indirect 13 is a two-child single-mask span node. Other pages are empty roots.

Do not regenerate with the current writer: LegacyEnvelopeImagesTest depends on
these as an independent old-writer oracle for every page kind.

Exception, made by hand for the compact reference block (FMT-228): the child references of
5.bin and 13.bin. The old writer stored each of the eight references of the revision root as ten
bytes (no fragment, key -15, no hash) and each of the two children of the HOT indirect page as
nine. Those bytes were replaced by the block the wire table gives for them: base 00, hash form
00, and one byte 04 per reference without a key. No other byte of either image was touched, and
no writer produced the new bytes, so both images are still an oracle the current writer did not
write. 5.bin shrank from 128 to 58 bytes and 13.bin from 47 to 33.

Exception, made by hand for the retired structures (FMT-224): 2.bin and 5.bin. The name page lost
its number of arrays, four bytes that were zero. The revision root lost the last node key of the
changed-nodes index (eight bytes ff behind the last node key of the document) and the level of its
indirect pages (the second of three bytes 00). No other byte was touched, and no writer produced
the new bytes. 2.bin shrank from 25 to 21 bytes and 5.bin from 58 to 49.
