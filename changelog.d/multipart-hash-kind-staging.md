---
section: Fixed
---
- **Multipart resource creation rejects unsupported hash kinds before staging uploads.** JSON and XML use the same validation and 400 response as single-resource PUT (REST-216).
