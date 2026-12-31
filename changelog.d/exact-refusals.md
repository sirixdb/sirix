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
- **Breaking: one rule for every switch of the REST server.** `prettyPrint`, `nodeIdentity`, `plan`,
  `withResources`, `include-data`, `descendantCounts`, `useDeweyIDs`, `useConventionalValidTime` and
  `autoCreateValidTimeIndex` are on for `true` and for an empty value (`?prettyPrint`) and off for
  `false`; anything else answers 400 and names the parameter. `prettyPrint=false` used to indent. XML
  is answered as it is stored, and indented only with `prettyPrint`. See
  [REST-230](spec/REST-api.md#rest-230--a-switch-is-true-empty-or-false).
