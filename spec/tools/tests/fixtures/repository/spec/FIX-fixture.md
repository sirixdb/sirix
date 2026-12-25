# FIX — Fixture chapter

## Requirements

### FIX-101 — A requirement verified in a default lane

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Demo.java](../bundles/demo/src/main/java/demo/Demo.java)
- **Verified by:** [DefaultTest.java](../bundles/demo/src/test/java/demo/DefaultTest.java)
- **Evidence class:** code+test
- **Gap/note:** None.

The answer MUST be 42.

### FIX-102 — A requirement no test verifies

- **Level:** MUST
- **Status:** gap
- **Since:** 1.0
- **Code:** [Demo.java](../bundles/demo/src/main/java/demo/Demo.java)
- **Verified by:** No existing test mapped.
- **Evidence class:** code-only
- **Gap/note:** Deliberately unmapped.

The answer MUST NOT change between two calls.

### FIX-103 — A requirement verified only in an opt-in lane

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [Demo.java](../bundles/demo/src/main/java/demo/Demo.java)
- **Verified by:** [CrashTest.java](../bundles/demo/src/test/java/demo/CrashTest.java)
- **Evidence class:** code+test
- **Gap/note:** Runs weekly.

The answer MUST survive a crash.

## Traceability

| Requirement | Verification | Status |
|---|---|---|
| FIX-101 | DefaultTest | partial |
| FIX-102 | none | gap |
| FIX-103 | CrashTest | partial |
