---
section: Changed
---
- **An XML resource with an unsupported valid-time path is refused at creation** (behaviour change).
  Every path was accepted before, stored, and read by nothing. Each of the two paths must now be one
  step from the record element: `@name`, `@Q{uri}name`, `name` or `Q{uri}name`. Both must be
  attributes or both child elements, and they must differ. Any other path fails before the resource
  exists, and the error names it. Resources that already exist are not checked and stay readable;
  `xn:valid-at` and `xn:open-bitemporal` name an unsupported path of such a resource in their error.
  JSON paths are not affected. **Migration:** give a path in one of these forms, or leave the
  valid-time paths out
  ([CONF-112](spec/CONF-configuration.md#conf-112--valid-time-paths-of-an-xml-resource)).
