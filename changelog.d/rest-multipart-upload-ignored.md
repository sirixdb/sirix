---
section: Fixed
---
- **Multipart bulk creation imports its uploaded files again.** `POST /{database}` with a
  `multipart/form-data` body created the database, answered 201 and ignored every uploaded file,
  which stayed in the server's `file-uploads` directory; the route now imports each file as a
  resource named after it, applies `hashType` and `useDeweyIDs` to all of them, rejects a mixture of
  JSON and XML parts, an unsupported part content type, a missing part and an upload name that is
  not a safe path component with 400, and releases the staged upload files on success and failure
  ([postmortem](docs/postmortems/rest-multipart-upload-ignored.md)).
