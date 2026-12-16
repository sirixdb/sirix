---
section: Added
---
- **`xn:store` and `xn:load` take an options object** — the fourth argument is the commit message,
  as before, or an object with the members `hashType` (`NONE` or `ROLLING`), `descendantCounts`,
  `commitMessage` and `commitTimestamp`. The settings apply to every resource the call creates, in
  a new and in an existing database, and to nothing else. The object is validated before a
  database, a resource or a source is touched: an unknown member, a hash kind outside the domain, a
  value of the wrong kind and a fifth argument beside the object are refused, naming the member,
  and no default is substituted
  ([XML creation options](docs/STORE_LOAD_FUNCTIONS_SPEC.md#xml-creation-options),
  [CONF-111](spec/CONF-configuration.md#conf-111--supported-hash-kinds)).
