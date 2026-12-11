---
section: Changed
---
- **Kotlin Gradle plugin 2.5.0.** The compiler now honours Vert.x `@Nullable` annotations, so the
  REST handlers assert the current route, authenticated user, bound path parameter and JSON body
  those annotations mark as nullable and that the surrounding handlers already guarantee. An empty
  `/token` body is refused as 400 rather than failing later on a null JSON object.
