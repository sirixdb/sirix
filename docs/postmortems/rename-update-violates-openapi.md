# Bug: the API description required a type for every update of a diff

- Fix / issue: found by the property written for [#1555](https://github.com/sirixdb/sirix/issues/1555); requirement [REST-208](../../spec/REST-api.md#rest-208--json-only-diff)
- Symptom: `openapi.yaml` requires `type` in each `update` of a flat diff, while the server answers a rename with `name` alone. A generated client that validates its input refuses a correct answer.
- Trigger: rename an object member, commit, ask for the diff.
- Root cause: the schema was written from value updates.
- Why tests missed it: the response validator checks every body a test receives, but no REST test had received the diff of a rename.
- Regression test: `FlatDiffReplayTest`, whose random edits rename members.
- Lesson: [LESSONS.md](../LESSONS.md): the validator only sees what tests ask for; let a property ask.
