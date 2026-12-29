---
kind: row
---
| A new project with one dependency on SirixDB did not compile, then failed with `NoClassDefFoundError` inside a page class, then printed twenty lines of logging set-up. The guide asked for twelve JVM options; one was needed. The project's own tests always had every option, dependency and logging file. | Test a library from a program that has only what a user has: the published metadata, the documented options and nothing else. Do not give the build an option the user is not told about. A superfluous option causes no error, so remove each in turn and look, instead of adding to the list. | [Outside program](postmortems/library-used-from-an-outside-program.md), `FewestOptionsTest`, `PublishedClassesTest`, `MissingJvmOptionTest` |
