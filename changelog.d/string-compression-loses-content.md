---
section: Fixed
---
- **String compression no longer changes what a page holds.** With `StringCompressionType.FSST`, which is
  off by default, a commit could replace values of a full page by others, dropped the Dewey IDs of the
  strings it compressed, and could store unreadable text for a renamed member. There was no error. A
  resource written with `FSST` may be affected and its pages do not show it: create it again from its
  source. With Dewey IDs and `FSST`, new pages are larger, because they now hold the Dewey IDs.
