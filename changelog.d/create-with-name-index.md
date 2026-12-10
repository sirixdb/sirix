---
section: Added
---
- **Name indexes in the revision that creates a resource** — `PUT /{database}/{resource}` takes a
  repeatable `nameIndex=<field>` parameter, and `jn:store`, `jn:load`, `jn:replace-resource` and
  `jn:replace-resource-from` take a `nameIndexes` array in their options object. Each named field
  gets a name index built in the same transaction as the content, so revision 1 holds the document
  and its indexes instead of a second, index-only revision. `POST /{database}` builds no such
  index and refuses the parameter with a 400 rather than ignoring it
  ([REST-221](spec/REST-api.md#rest-221--name-indexes-built-by-the-creating-commit)).
