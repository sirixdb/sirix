---
section: Changed
---
- **Breaking: exact refusals of the REST server.** A read that selects its revisions in several
  ways, or names one end of a range only, answers 400 instead of picking one; `/history` refuses
  `revisions` together with a range. A body that cannot be parsed answers 400 instead of 500, and a
  JSON update no longer takes `nope` for a string or drops what follows the first value,
  and `PUT` no longer stores two values as one document. An
  unsupported `Content-Type`, or a document in the format the database does not store, answers 415;
  an `Accept` that names only the other format answers 406. See
  [REST-203](spec/REST-api.md#rest-203--serialization-revision-selection) and
  [REST-227](spec/REST-api.md#rest-227--a-body-or-a-format-the-route-cannot-take).
