---
kind: row
---
| A handler shared by two routes inferred its operation from a missing path parameter, so the multipart bulk-creation route silently created only the database; its one test asserted the success status and an untouched neighbour, both of which doing nothing satisfies. | Tell a shared handler which operation it serves instead of inferring it from an absent path parameter, and give every creation route an oracle that reads the created resources — and the route's temporary files — back. | [Multipart upload write-up](postmortems/rest-multipart-upload-ignored.md), `MultipartResourceUploadTest` |
