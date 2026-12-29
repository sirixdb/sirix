# Bug: lesson notes blocked changelog validation

- Fix / issue: PR #1733, Changelog fragments and CI verdict failures.
- Symptom: the changelog check exited with code 2 before checking shared-file edits; the final
  CI verdict consequently reported Changelog fragments as failed.
- Trigger: run `python3 .github/scripts/changelog_fragments.py check --base-sha
  1162284379c89056e00d4c25a3bfe0bc795c0ca8` with the seven new lesson notes.
- Root cause: the notes were written as standalone Markdown documents without the `kind: note`
  front matter required by both validation and release collection.
- Why tests missed it: fragment tests exercised synthetic inputs but did not validate the
  repository's own fragment inventory.
- Regression test: `ParseFragment.test_repository_fragments_satisfy_the_published_format` invokes
  the real loader on the shipped collector inputs, with allowed values from
  [the format contract](../../changelog.d/README.md). It failed before the metadata correction.
- Lesson: validate the actual collector inputs as well as synthetic parser cases; see
  [Lessons](../LESSONS.md). All seven bodies remain verbatim note entries.
