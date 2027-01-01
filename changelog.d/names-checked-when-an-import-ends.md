---
section: Fixed
---
- **An XML import cannot leave names that contradict each other.** While the edit script of an import runs, an element
  may hold names of both documents. They are now checked when it ends: a prefix bound to two namespaces on one element,
  or an attribute that stands there twice, fails the import, and nothing is stored. Only a source that was written name
  by name through the API can have such an element; no XML file can (JAPI-310).
  The declaration `xmlns=""` on an element without a namespace is no contradiction: an import with one, and a rename to
  one, were refused.
