---
section: Fixed
---
- An index whose creation fails leaves no definition behind. Before, the next commit stored it, and no transaction that writes could
  be opened on the resource any more. A path or CAS index in a resource without a path summary, and a CAS index of the type
  `xs:QName`, are refused with a message that says why.
