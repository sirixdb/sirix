---
section: Added
---
- **The REST route for valid-time splits takes XML resources too.** `POST /{database}/{resource}/valid-time/split` changes or deletes elements of an XML resource for a part of their valid time, with the body, the statuses and the `If-Match` rules it has for JSON. The paths of the patch name child elements and attributes, such as `address/city` or `@status`. The resource must have valid-time paths: create it in Java or with `xn:store`, because `PUT` does not take them for XML yet.
