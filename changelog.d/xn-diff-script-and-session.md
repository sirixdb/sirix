---
section: Fixed
---
- **`xn:diff` answers a script that can be applied (QRY-901).** After a node was appended as the last
  sibling, the update script placed it `before` the new node itself, which the first revision does not
  hold, so the script failed; a node moved to the last place was lost. Insertions are now placed by a
  node of the first revision, and siblings inserted next to each other are one insertion in their
  order. Scripts were also wrong, or could not be compiled, for an attribute removed and set again,
  new namespace declarations, inserted comments and processing instructions, names in a namespace, and
  values with quotes, backslashes, braces, carriage returns, emoji or only white space. New data of a
  processing instruction was not reported as a difference, by `xn:diff` and by the XML diffs of
  `DiffFactory`.
  The text of scripts that worked before can differ too: several siblings inserted together are now one
  `insert nodes (…)`, the changes of an element's attributes are ordered by attribute, and an element
  whose namespace declarations changed is replaced as a whole.
- **`xn:diff` leaves the session of the resource open (QRY-902).** It closed the session it shares with
  the query context, so a cached `xn:doc` or `xn:open` of the same resource then failed with
  `Transaction is already closed`, and a writer open during the diff could not commit.
