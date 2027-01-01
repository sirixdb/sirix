---
section: Fixed
---
- **Updates of XML names and attributes.** A query may delete and insert an attribute of one name, exchange the names of
  two attributes or replace one by a name that another one gives up; some of these failed, and others lost the new
  attribute without a word. An element that would get two attributes of one name fails with `XUDY0021` instead of losing
  one of the values, and prefixes in conflict with `XUDY0023` and `XUDY0024`. A new name whose prefix is not in scope
  brings its namespace declaration; without it the document could not be read again.
