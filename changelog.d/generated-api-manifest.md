---
section: Added
---
- **The list of the public Java API is generated, and a check of later releases against 1.0 is
  ready.** [`spec/JAPI-stable-api-manifest.md`](spec/JAPI-stable-api-manifest.md) now comes from the
  compiled classes: every public and protected member of the listed types, the types their signatures expose, and the
  public types that have no tier. CI fails and names the member when the list and the code differ
  ([JAPI-115](spec/JAPI-java-api.md#japi-115--the-inventory-is-generated-from-the-compiled-classes)).
  27 members and 13 exposed types that the hand-kept list had missed are marked as open questions. Once
  1.0 is frozen, CI fails when a build breaks a stable declaration of it
  ([JAPI-116](spec/JAPI-java-api.md#japi-116--freezing-a-release-and-comparing-later-ones-with-it)).
  No API changes.
