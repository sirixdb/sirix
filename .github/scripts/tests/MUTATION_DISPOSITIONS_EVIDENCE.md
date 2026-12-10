# Mutation dispositions of the evidence scripts (mutmut)

Self-mutation record for [`evidence_manifest.py`](../evidence_manifest.py) (CONV-307) and
[`fail_before.py`](../fail_before.py) (CONV-308), kept by the rules of the Java lane
([CONV-103](../../../spec/CONV-conventions.md#conv-103--specification-before-implementation),
[CONV-201](../../../spec/CONV-conventions.md#conv-201--mutation-disposition-record)) and of the
sibling records [MUTATION_DISPOSITIONS.md](MUTATION_DISPOSITIONS.md) and
[MUTATION_DISPOSITIONS_PRIVATE_TEXT_GATE.md](MUTATION_DISPOSITIONS_PRIVATE_TEXT_GATE.md): every
surviving mutant is killed by a behaviour test, removed with code that had no observable effect,
listed as `killed-out-of-lane` with its counterfactual, or listed below as equivalent with its
reason. No test was written to kill a mutant; each round's survivors were read as a question about
unasserted behaviour, and the answer was a behaviour test derived from the requirement it belongs
to.

Run: mutmut 3.8.1 against `evidence_manifest.py` (blob `b2e96b20206172aabac4957c4a40b504fe1f8f61`) and `fail_before.py` (blob `4fcacd29c42324867e3e1be4a82cf832cd071307`),
with `tests/evidence_fixture.py` (blob `037600b41565010a19f7a55fa565b60c5c1781c7`), `tests/test_evidence_manifest.py` (blob `a92d9b842577eb852a8b5a0cea56bdf0d2313ec3`)
and `tests/test_fail_before.py` (blob `c5635a1a1899e8cea44a277b7a32471fc19054b3`), 169 tests (166 of them in the lane). Totals: **2412 mutants, 2154
killed, 14 timeouts, 2 killed by the memory cap, 240 survived, 2
without a covering test in the lane**. The blob IDs identify the exact revision measured; run
`git hash-object` on a file to check it against this record. After the run, the fixture's `run_main` began collecting
garbage before it captures output, and `test_evidence_manifest.py` gained the regression test for
that (`OutputTest.test_garbage_an_earlier_test_left_does_not_reach_the_output`); the two files are
now blobs `6646cfd3419e3de9c3b7a7efda30d751b0a42f28` and `5fe9b3d777dc11a3785895e0edba8da5a02e8414`. Neither script changed, and the change only
adds a test and a collection before capture, so no mutant killed in the run measured here can
survive the current tests. Every line of both scripts is a line
this change wrote, so every survivor is listed here. Mutant names are mutmut's and are valid for
those blobs only.

Reproduce: copy both scripts and `tests/` into a scratch project whose `setup.cfg` reads

```ini
[mutmut]
source_paths =
    evidence_manifest.py
    fail_before.py
tests_dir = tests/
pytest_add_cli_args =
    -k
    not CommandLineTest
```

(a comma-separated `source_paths` is read as one path), and run mutmut inside a memory-capped
scope, never unbounded:

```bash
systemd-run --user --scope -p MemoryMax=3G -p MemorySwapMax=0 -p OOMPolicy=continue \
  nice -n 19 mutmut run --max-children 2
```

The cap is required: two mutants below loop forever while appending to a list, and without it their
children grew to 16 GB and took other processes with them. `OOMPolicy=continue` keeps the run going
when the cap kills one child; the default stops the whole scope. `CommandLineTest` is deselected
because it copies the module's source into a fresh repository and runs it as a program, and under
mutmut that source is the instrumented copy, which cannot start outside mutmut's project; the
mutants only it observes are recorded as `killed-out-of-lane` below.

## Rounds: what the survivors asked, and what answered them

The first full run left 365 survivors of 2296; the second, 263 of 2297; the third, 229 of 2285;
the fourth, 228 of 2288; after the command-line rules of CONV-309 were added, a scoped run of the
changed functions left 84 of 812; the run measured here, 240 of 2412.
None was answered by a test aimed at a mutant; each was read as behaviour the suite did not yet
assert, or as code with no observable effect:

- Removed as having no observable effect (CONV-103 resolution 4): a second check that a changed
  manifest's name holds no `/`, which the name rule already refuses; and re-parsing a manifest built
  from entries that were each validated before they were added.
- Made stricter by the specification (CONV-307 now says so): every ledger line must be a JSON
  object, blank lines included, and a run row whose `arms` is not an object has no arm; a written
  manifest is JSON indented by two spaces with a final newline.
- Answered by behaviour tests derived from the requirements: that a refusal names the manifest, the
  entry and the cause, and that a malformed head, a missing commit, an unreadable manifest and every
  missing option are named (CONV-307 *Fail closed*); that every judged entry is one
  `<manifest>:<id>: <verdict>` line; that the Java lexer keeps a comment-only change neutral beside
  every literal kind, around any identifier, at the end of a file without a final newline, and
  still sees a change after a literal or a string that spans a line (rule 3); that a Python comment
  after a last line without a newline is neutral; that a path beginning with `-` or holding a tab,
  and a symbolic link whose target changes only in spacing, are judged correctly; that every
  differing path, and a staged rename beside another path, is named by the cleanliness refusal;
  that the ledger mismatch names the commit the run measured; that a `fail-before` entry's problems
  say which arm failed; that the base arm runs only for tests that pass at the head, applies a
  test source whose path begins with `-`, and that an entry ID never ends in a separator; and that
  both scripts run as installed programs, finding the repository they are installed in, with each
  `running` line printed before the run it announces (CONV-307, CONV-308).

The last round found a defect in the script itself, not only a missing assertion. CONV-308 requires
the base arm to run at the merge base and the head to be restored whatever the arms did. Two
survivors asked whether that holds when the checkout is not the plain case: `git checkout` takes a
branch whose name equals a commit ID before the commit, so beside a branch named like the merge
base the base arm ran at that branch's commit, and the proof reported `passes-before` for a test
that does fail before; and a build that rewrites a tracked test source (as golden-file tests do)
makes a restore without `-f` refuse. Both are now tests (`CheckoutRestoreTest`), every commit the
script checks out is peeled (`^{commit}`), and the restore keeps `-f`. CONV-308's promise that the
restore command is printed before the tree moves is held by a test that kills the script from a
`post-checkout` hook during the base arm's first checkout and finds the command in its output.

The CONV-309 round (the command line is untrusted: allow-listed revisions, `--end-of-options`,
manifest and ledger paths confined to their roots after links resolve, a heap rebuilt from its
number) left survivors that asked whether a refusal names the manifest as the operator gave it,
whether `record-ledger` reads a ledger inside the repository, and whether the heap given is the
heap Gradle gets (a mutant that turned every `g` into `m` survived). Each is now a test. The guard
that the heap is a string was removed: the command line always supplies one.

What remains below is killed by the memory cap, killed out of lane, or changes wording, help text
or nothing observable at all.

## killed by the memory cap: 2

Each mutant turns the field index of `dirty_paths` into a value that never reaches the end of `git status -z` output, so the loop appends paths forever: the program never terminates and its memory grows without bound, which is observably different from the original's prompt return. Under the 3 GB cap the cgroup OOM killer ends the child and mutmut records it as `segfault` (killed by a signal). Each was also run alone in its own capped scope, and the kernel log names the kill: `Memory cgroup out of memory: Killed process ... (mutmut) ... anon-rss:3124...kB` with the unit's `A process of this unit has been killed by the OOM killer`. The same mutants are behind every unscoped `Out of memory: Killed process ... (mutmut)` line of the earlier rounds (one in the first, three in the second and third; the second and third counted a third, `x_dirty_paths__mutmut_29`, which in this run fails a test before it can run away).

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_dirty_paths__mutmut_28` | `index += 1` | `index = 1` |
| `evidence_manifest.x_dirty_paths__mutmut_41` | `index += 1  # the source path of a rename or copy follows as its own field` | `index -= 1  # the source path of a rename or copy follows as its own field` |

## killed-out-of-lane: 9

These mutants change what the installed program prints or where it looks for its repository. Only `CommandLineTest` observes that, and it cannot run under mutmut (see *Reproduce*). Each counterfactual below injected exactly the mutant into a scratch copy of `.github/scripts`, ran the test in its own process, and reversed the patch; the touched file's SHA-256 is the same before injection and after reversal. mutmut reports the two `repository_root` mutants as without a covering test and the others as survived, because the lane deselects the only test that covers them.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_repository_root__mutmut_1` | `return Path(__file__).resolve().parents[2]` | `return Path(None).resolve().parents[2]` |
| `evidence_manifest.x_repository_root__mutmut_2` | `return Path(__file__).resolve().parents[2]` | `return Path(__file__).resolve().parents[3]` |
| `fail_before.x_run_arm__mutmut_15` | `print('running %s' % shlex.join(command), flush=True)` | `print('running %s' % shlex.join(command), flush=None)` |
| `fail_before.x_run_arm__mutmut_17` | `print('running %s' % shlex.join(command), flush=True)` | `print('running %s' % shlex.join(command), )` |
| `fail_before.x_run_arm__mutmut_19` | `print('running %s' % shlex.join(command), flush=True)` | `print('XXrunning %sXX' % shlex.join(command), flush=True)` |
| `fail_before.x_run_arm__mutmut_22` | `print('running %s' % shlex.join(command), flush=True)` | `print('running %s' % shlex.join(command), flush=False)` |
| `fail_before.x_prove__mutmut_81` | `'git checkout -f %s' % (base, origin), flush=True)` | `'git checkout -f %s' % (base, origin), flush=None)` |
| `fail_before.x_prove__mutmut_83` | `'git checkout -f %s' % (base, origin), flush=True)` | `'git checkout -f %s' % (base, origin), )` |
| `fail_before.x_prove__mutmut_89` | `'git checkout -f %s' % (base, origin), flush=True)` | `'git checkout -f %s' % (base, origin), flush=False)` |

### Counterfactuals

#### Mutant `evidence_manifest.py`: `return Path(None).resolve().parents[2]`

- command: `python3 -B -m unittest test_evidence_manifest.CommandLineTest` (in `.github/scripts/tests`)
- baseline_exit: 0; injected_exit: 1
- failure: `TypeError: argument should be a str or an os.PathLike object where __fspath__ returns a str, not 'NoneType'`
- sources: `.github/scripts/evidence_manifest.py` sha256 `d21a82eb7a479ce1dbd0647b21a0b8f7f9ec85720d60ee113ad2f32372c3339b`, identical after reversal

```diff
--- .github/scripts/evidence_manifest.py
+++ .github/scripts/evidence_manifest.py
@@ -681 +681 @@
-    return Path(__file__).resolve().parents[2]
+    return Path(None).resolve().parents[2]
```

#### Mutant `evidence_manifest.py`: `return Path(__file__).resolve().parents[3]`

- command: `python3 -B -m unittest test_evidence_manifest.CommandLineTest` (in `.github/scripts/tests`)
- baseline_exit: 0; injected_exit: 1
- failure: `AssertionError: 0 != 2 : ::error::git rev-parse HEAD failed with status 128: fatal: not a git repository (or any of the parent directories): .git`
- sources: `.github/scripts/evidence_manifest.py` sha256 `d21a82eb7a479ce1dbd0647b21a0b8f7f9ec85720d60ee113ad2f32372c3339b`, identical after reversal

```diff
--- .github/scripts/evidence_manifest.py
+++ .github/scripts/evidence_manifest.py
@@ -681 +681 @@
-    return Path(__file__).resolve().parents[2]
+    return Path(__file__).resolve().parents[3]
```

#### Mutant `fail_before.py`: `print('running %s' % shlex.join(command), flush=None)`

- command: `python3 -B -m unittest test_fail_before.CommandLineTest` (in `.github/scripts/tests`)
- baseline_exit: 0; injected_exit: 1
- failure: `AssertionError: False is not true : ['> Task :core:test', 'running ./gradlew --no-daemon --console=plain -Dorg.gradle.jvmargs=-Xmx2g -PtestHeapMin=512m -PtestHeapMax=2g :core:test --rerun --tests a.BugTest', 'moving the `
- sources: `.github/scripts/fail_before.py` sha256 `7a7fd190a228f7686e38e1c8da76121d63c900b11f8c0bae140e6483d75b6e0b`, identical after reversal

```diff
--- .github/scripts/fail_before.py
+++ .github/scripts/fail_before.py
@@ -166 +166 @@
-    print('running %s' % shlex.join(command), flush=True)
+    print('running %s' % shlex.join(command), flush=None)
```

#### Mutant `fail_before.py`: `print('running %s' % shlex.join(command), )`

- command: `python3 -B -m unittest test_fail_before.CommandLineTest` (in `.github/scripts/tests`)
- baseline_exit: 0; injected_exit: 1
- failure: `AssertionError: False is not true : ['> Task :core:test', 'running ./gradlew --no-daemon --console=plain -Dorg.gradle.jvmargs=-Xmx2g -PtestHeapMin=512m -PtestHeapMax=2g :core:test --rerun --tests a.BugTest', 'moving the `
- sources: `.github/scripts/fail_before.py` sha256 `7a7fd190a228f7686e38e1c8da76121d63c900b11f8c0bae140e6483d75b6e0b`, identical after reversal

```diff
--- .github/scripts/fail_before.py
+++ .github/scripts/fail_before.py
@@ -166 +166 @@
-    print('running %s' % shlex.join(command), flush=True)
+    print('running %s' % shlex.join(command), )
```

#### Mutant `fail_before.py`: `print('XXrunning %sXX' % shlex.join(command), flush=True)`

- command: `python3 -B -m unittest test_fail_before.CommandLineTest` (in `.github/scripts/tests`)
- baseline_exit: 0; injected_exit: 1
- failure: `AssertionError: False is not true : ['XXrunning ./gradlew --no-daemon --console=plain -Dorg.gradle.jvmargs=-Xmx2g -PtestHeapMin=512m -PtestHeapMax=2g :core:test --rerun --tests a.BugTestXX', '> Task :core:test', 'moving `
- sources: `.github/scripts/fail_before.py` sha256 `7a7fd190a228f7686e38e1c8da76121d63c900b11f8c0bae140e6483d75b6e0b`, identical after reversal

```diff
--- .github/scripts/fail_before.py
+++ .github/scripts/fail_before.py
@@ -166 +166 @@
-    print('running %s' % shlex.join(command), flush=True)
+    print('XXrunning %sXX' % shlex.join(command), flush=True)
```

#### Mutant `fail_before.py`: `print('running %s' % shlex.join(command), flush=False)`

- command: `python3 -B -m unittest test_fail_before.CommandLineTest` (in `.github/scripts/tests`)
- baseline_exit: 0; injected_exit: 1
- failure: `AssertionError: False is not true : ['> Task :core:test', 'running ./gradlew --no-daemon --console=plain -Dorg.gradle.jvmargs=-Xmx2g -PtestHeapMin=512m -PtestHeapMax=2g :core:test --rerun --tests a.BugTest', 'moving the `
- sources: `.github/scripts/fail_before.py` sha256 `7a7fd190a228f7686e38e1c8da76121d63c900b11f8c0bae140e6483d75b6e0b`, identical after reversal

```diff
--- .github/scripts/fail_before.py
+++ .github/scripts/fail_before.py
@@ -166 +166 @@
-    print('running %s' % shlex.join(command), flush=True)
+    print('running %s' % shlex.join(command), flush=False)
```

#### Mutant `fail_before.py`: `'git checkout -f %s' % (base, origin), flush=None)`

- command: `python3 -B -m unittest test_fail_before.CommandLineTest` (in `.github/scripts/tests`)
- baseline_exit: 0; injected_exit: 1
- failure: `AssertionError: 'if this process is killed, restore it with: git checkout -f fix' not found in 'running ./gradlew --no-daemon --console=plain -Dorg.gradle.jvmargs=-Xmx2g -PtestHeapMin=512m -PtestHeapMax=2g :core:test --r`
- sources: `.github/scripts/fail_before.py` sha256 `7a7fd190a228f7686e38e1c8da76121d63c900b11f8c0bae140e6483d75b6e0b`, identical after reversal

```diff
--- .github/scripts/fail_before.py
+++ .github/scripts/fail_before.py
@@ -261 +261 @@
-              'git checkout -f %s' % (base, origin), flush=True)
+              'git checkout -f %s' % (base, origin), flush=None)
```

#### Mutant `fail_before.py`: `'git checkout -f %s' % (base, origin), )`

- command: `python3 -B -m unittest test_fail_before.CommandLineTest` (in `.github/scripts/tests`)
- baseline_exit: 0; injected_exit: 1
- failure: `AssertionError: 'if this process is killed, restore it with: git checkout -f fix' not found in 'running ./gradlew --no-daemon --console=plain -Dorg.gradle.jvmargs=-Xmx2g -PtestHeapMin=512m -PtestHeapMax=2g :core:test --r`
- sources: `.github/scripts/fail_before.py` sha256 `7a7fd190a228f7686e38e1c8da76121d63c900b11f8c0bae140e6483d75b6e0b`, identical after reversal

```diff
--- .github/scripts/fail_before.py
+++ .github/scripts/fail_before.py
@@ -261 +261 @@
-              'git checkout -f %s' % (base, origin), flush=True)
+              'git checkout -f %s' % (base, origin), )
```

#### Mutant `fail_before.py`: `'git checkout -f %s' % (base, origin), flush=False)`

- command: `python3 -B -m unittest test_fail_before.CommandLineTest` (in `.github/scripts/tests`)
- baseline_exit: 0; injected_exit: 1
- failure: `AssertionError: 'if this process is killed, restore it with: git checkout -f fix' not found in 'running ./gradlew --no-daemon --console=plain -Dorg.gradle.jvmargs=-Xmx2g -PtestHeapMin=512m -PtestHeapMax=2g :core:test --r`
- sources: `.github/scripts/fail_before.py` sha256 `7a7fd190a228f7686e38e1c8da76121d63c900b11f8c0bae140e6483d75b6e0b`, identical after reversal

```diff
--- .github/scripts/fail_before.py
+++ .github/scripts/fail_before.py
@@ -261 +261 @@
-              'git checkout -f %s' % (base, origin), flush=True)
+              'git checkout -f %s' % (base, origin), flush=False)
```


## equivalent (wording): 86

CONV-307 and CONV-308 fix what a message must carry: the manifest, the entry ID and the cause of a refusal, the verdict of an entry, the paths of a stale entry, the arm that failed. The words around those elements, their letter case and an added `XX` decoration are not specified, and neither is the separator between the elements of a list. Each mutant below keeps every specified element and changes only that wording; none touches a format directive. (`fail_before.py` prints its refusal as `::error::` like its siblings, but it runs in the operator's checkout and CONV-308 specifies no annotation for it.)

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_git_bytes__mutmut_23` | `raise EvidenceError('git %s failed with status %d: %s'` | `raise EvidenceError('XXgit %s failed with status %d: %sXX'` |
| `evidence_manifest.x_git_bytes__mutmut_26` | `% (' '.join(arguments), completed.returncode,` | `% ('XX XX'.join(arguments), completed.returncode,` |
| `evidence_manifest.x_git__mutmut_9` | `raise EvidenceError('the output of "git %s" is not valid UTF-8' % ' '.join(arguments))` | `raise EvidenceError('XXthe output of "git %s" is not valid UTF-8XX' % ' '.join(arguments))` |
| `evidence_manifest.x_git__mutmut_13` | `raise EvidenceError('the output of "git %s" is not valid UTF-8' % ' '.join(arguments))` | `raise EvidenceError('the output of "git %s" is not valid UTF-8' % 'XX XX'.join(arguments))` |
| `evidence_manifest.x_require_commit__mutmut_23` | `raise EvidenceError('%s %s is not a commit in this clone: push the commit the evidence '` | `raise EvidenceError('XX%s %s is not a commit in this clone: push the commit the evidence XX'` |
| `evidence_manifest.x_require_commit__mutmut_25` | `'ran on, or record the evidence again on the head' % (what, value))` | `'XXran on, or record the evidence again on the headXX' % (what, value))` |
| `evidence_manifest.x_require_commit__mutmut_26` | `'ran on, or record the evidence again on the head' % (what, value))` | `'RAN ON, OR RECORD THE EVIDENCE AGAIN ON THE HEAD' % (what, value))` |
| `evidence_manifest.x_require_commit__mutmut_30` | `raise EvidenceError('%s must be a full 40-character lowercase hexadecimal commit ID' % what)` | `raise EvidenceError('%s must be a full 40-character lowercase hexadecimal commit id' % what)` |
| `evidence_manifest.x_require_revision__mutmut_7` | `raise EvidenceError('%s must be a hexadecimal commit ID or a ref name made of letters, digits '` | `raise EvidenceError('XX%s must be a hexadecimal commit ID or a ref name made of letters, digits XX'` |
| `evidence_manifest.x_require_revision__mutmut_10` | `'and . _ / - that starts with a letter or digit: %r' % (what, value))` | `'XXand . _ / - that starts with a letter or digit: %rXX' % (what, value))` |
| `evidence_manifest.x_confined__mutmut_15` | `raise EvidenceError('%s %s resolves to %s, which is outside %s'` | `raise EvidenceError('XX%s %s resolves to %s, which is outside %sXX'` |
| `evidence_manifest.x_validate_entry__mutmut_4` | `raise EvidenceError('%s: every entry must be an object' % label)` | `raise EvidenceError('XX%s: every entry must be an objectXX' % label)` |
| `evidence_manifest.x_validate_entry__mutmut_16` | `raise EvidenceError('%s: an entry id must match %s' % (label, NAME.pattern))` | `raise EvidenceError('XX%s: an entry id must match %sXX' % (label, NAME.pattern))` |
| `evidence_manifest.x_validate_entry__mutmut_29` | `raise EvidenceError('%s: unknown kind %r; the kinds are %s'` | `raise EvidenceError('XX%s: unknown kind %r; the kinds are %sXX'` |
| `evidence_manifest.x_validate_entry__mutmut_32` | `% (where, kind, ', '.join(KIND_FIELDS)))` | `% (where, kind, 'XX, XX'.join(KIND_FIELDS)))` |
| `evidence_manifest.x_validate_entry__mutmut_42` | `raise EvidenceError('%s: missing field(s) %s' % (where, ', '.join(missing)))` | `raise EvidenceError('XX%s: missing field(s) %sXX' % (where, ', '.join(missing)))` |
| `evidence_manifest.x_validate_entry__mutmut_45` | `raise EvidenceError('%s: missing field(s) %s' % (where, ', '.join(missing)))` | `raise EvidenceError('%s: missing field(s) %s' % (where, 'XX, XX'.join(missing)))` |
| `evidence_manifest.x_validate_entry__mutmut_48` | `raise EvidenceError('%s: field(s) %s are not part of a %s entry'` | `raise EvidenceError('XX%s: field(s) %s are not part of a %s entryXX'` |
| `evidence_manifest.x_validate_entry__mutmut_51` | `% (where, ', '.join(unknown), kind))` | `% (where, 'XX, XX'.join(unknown), kind))` |
| `evidence_manifest.x_validate_entry__mutmut_60` | `raise EvidenceError('%s: commit must be a full 40-character lowercase hexadecimal ID'` | `raise EvidenceError('XX%s: commit must be a full 40-character lowercase hexadecimal IDXX'` |
| `evidence_manifest.x_validate_entry__mutmut_61` | `raise EvidenceError('%s: commit must be a full 40-character lowercase hexadecimal ID'` | `raise EvidenceError('%s: commit must be a full 40-character lowercase hexadecimal id'` |
| `evidence_manifest.x_validate_entry__mutmut_71` | `raise EvidenceError('%s: %s' % (where, problem))` | `raise EvidenceError('XX%s: %sXX' % (where, problem))` |
| `evidence_manifest.x__kind_problem__mutmut_11` | `return 'argv must be a non-empty list of strings'` | `return 'XXargv must be a non-empty list of stringsXX'` |
| `evidence_manifest.x__kind_problem__mutmut_20` | `return 'rerun must be true or false'` | `return 'XXrerun must be true or falseXX'` |
| `evidence_manifest.x__kind_problem__mutmut_29` | `return 'run must be a results-ledger run ID (YYYYMMDDTHHMMSSZ-xxxxxxxx)'` | `return 'XXrun must be a results-ledger run ID (YYYYMMDDTHHMMSSZ-xxxxxxxx)XX'` |
| `evidence_manifest.x__kind_problem__mutmut_30` | `return 'run must be a results-ledger run ID (YYYYMMDDTHHMMSSZ-xxxxxxxx)'` | `return 'run must be a results-ledger run id (yyyymmddthhmmssz-xxxxxxxx)'` |
| `evidence_manifest.x__kind_problem__mutmut_36` | `return 'arm must be one of %s' % ', '.join(ARMS)` | `return 'XXarm must be one of %sXX' % ', '.join(ARMS)` |
| `evidence_manifest.x__kind_problem__mutmut_39` | `return 'arm must be one of %s' % ', '.join(ARMS)` | `return 'arm must be one of %s' % 'XX, XX'.join(ARMS)` |
| `evidence_manifest.x__kind_problem__mutmut_46` | `return 'base must be a full 40-character lowercase hexadecimal ID'` | `return 'XXbase must be a full 40-character lowercase hexadecimal IDXX'` |
| `evidence_manifest.x__kind_problem__mutmut_47` | `return 'base must be a full 40-character lowercase hexadecimal ID'` | `return 'base must be a full 40-character lowercase hexadecimal id'` |
| `evidence_manifest.x__kind_problem__mutmut_57` | `return '%s must be a non-empty string' % field` | `return 'XX%s must be a non-empty stringXX' % field` |
| `evidence_manifest.x__kind_problem__mutmut_63` | `return 'verdict must be one of %s' % ', '.join(VERDICTS)` | `return 'XXverdict must be one of %sXX' % ', '.join(VERDICTS)` |
| `evidence_manifest.x__kind_problem__mutmut_66` | `return 'verdict must be one of %s' % ', '.join(VERDICTS)` | `return 'verdict must be one of %s' % 'XX, XX'.join(VERDICTS)` |
| `evidence_manifest.x__kind_problem__mutmut_72` | `return '%s must be an integer or null' % field` | `return 'XX%s must be an integer or nullXX' % field` |
| `evidence_manifest.x__kind_problem__mutmut_77` | `return '%s must be a non-negative integer or null' % field` | `return 'XX%s must be a non-negative integer or nullXX' % field` |
| `evidence_manifest.x_parse_manifest__mutmut_8` | `raise EvidenceError('%s is not valid UTF-8' % label)` | `raise EvidenceError('XX%s is not valid UTF-8XX' % label)` |
| `evidence_manifest.x_parse_manifest__mutmut_26` | `raise EvidenceError('%s must be an object with exactly "schema" and "entries"' % label)` | `raise EvidenceError('XX%s must be an object with exactly "schema" and "entries"XX' % label)` |
| `evidence_manifest.x_parse_manifest__mutmut_38` | `raise EvidenceError('%s: unknown schema %r; this check reads schema %d'` | `raise EvidenceError('XX%s: unknown schema %r; this check reads schema %dXX'` |
| `evidence_manifest.x_parse_manifest__mutmut_50` | `raise EvidenceError('%s: entries must be a non-empty list' % label)` | `raise EvidenceError('XX%s: entries must be a non-empty listXX' % label)` |
| `evidence_manifest.x_parse_manifest__mutmut_62` | `raise EvidenceError('%s: id %s appears twice' % (label, entry['id']))` | `raise EvidenceError('XX%s: id %s appears twiceXX' % (label, entry['id']))` |
| `evidence_manifest.x_read_manifest__mutmut_10` | `raise EvidenceError('%s cannot be read: %s' % (label, error.strerror))` | `raise EvidenceError('XX%s cannot be read: %sXX' % (label, error.strerror))` |
| `evidence_manifest.x_manifest_target__mutmut_20` | `raise EvidenceError('a manifest is %s<name>.json, the name matching %s and not made of '` | `raise EvidenceError('XXa manifest is %s<name>.json, the name matching %s and not made of XX'` |
| `evidence_manifest.x_manifest_target__mutmut_22` | `'digits only' % (EVIDENCE_DIRECTORY, NAME.pattern))` | `'XXdigits onlyXX' % (EVIDENCE_DIRECTORY, NAME.pattern))` |
| `evidence_manifest.x_manifest_target__mutmut_23` | `'digits only' % (EVIDENCE_DIRECTORY, NAME.pattern))` | `'DIGITS ONLY' % (EVIDENCE_DIRECTORY, NAME.pattern))` |
| `evidence_manifest.x_load_ledger__mutmut_18` | `raise EvidenceError('ledger %s cannot be read: %s' % (path, error.strerror))` | `raise EvidenceError('XXledger %s cannot be read: %sXX' % (path, error.strerror))` |
| `evidence_manifest.x_load_ledger__mutmut_22` | `raise EvidenceError('ledger %s is not valid UTF-8' % path)` | `raise EvidenceError('XXledger %s is not valid UTF-8XX' % path)` |
| `evidence_manifest.x_load_ledger__mutmut_35` | `raise EvidenceError('ledger %s line %d is not JSON' % (path, number))` | `raise EvidenceError('XXledger %s line %d is not JSONXX' % (path, number))` |
| `evidence_manifest.x_load_ledger__mutmut_41` | `raise EvidenceError('ledger %s line %d is not a JSON object' % (path, number))` | `raise EvidenceError('XXledger %s line %d is not a JSON objectXX' % (path, number))` |
| `evidence_manifest.x_ledger_mismatch__mutmut_7` | `return 'run %s is not in the ledger' % entry['run']` | `return 'XXrun %s is not in the ledgerXX' % entry['run']` |
| `evidence_manifest.x_ledger_mismatch__mutmut_36` | `return 'run %s measured %s on %s, not on %s' % (` | `return 'XXrun %s measured %s on %s, not on %sXX' % (` |
| `evidence_manifest.x_ledger_mismatch__mutmut_53` | `return 'run %s measured %s on a dirty tree' % (entry['run'], entry['arm'])` | `return 'XXrun %s measured %s on a dirty treeXX' % (entry['run'], entry['arm'])` |
| `evidence_manifest.x_rerun_entry__mutmut_10` | `return 'cannot start %s' % shlex.join(entry['argv'])` | `return 'XXcannot start %sXX' % shlex.join(entry['argv'])` |
| `evidence_manifest.x_changed_manifests__mutmut_40` | `raise EvidenceError('%s is not a manifest: a manifest is %s<name>.json, the name '` | `raise EvidenceError('XX%s is not a manifest: a manifest is %s<name>.json, the name XX'` |
| `evidence_manifest.x_changed_manifests__mutmut_42` | `'matching %s and not made of digits only'` | `'XXmatching %s and not made of digits onlyXX'` |
| `evidence_manifest.x_judge_entry__mutmut_26` | `problems.append('stale: %d path(s) changed since %s: %s'` | `problems.append('XXstale: %d path(s) changed since %s: %sXX'` |
| `evidence_manifest.x_judge_entry__mutmut_31` | `% (len(stale), entry['commit'], ', '.join(stale)))` | `% (len(stale), entry['commit'], 'XX, XX'.join(stale)))` |
| `evidence_manifest.x_judge_entry__mutmut_38` | `notes.append('ledger row not read')` | `notes.append('XXledger row not readXX')` |
| `evidence_manifest.x_check__mutmut_39` | `raise EvidenceError('--rerun runs at the head, but the checkout is not at %s' % head)` | `raise EvidenceError('XX--rerun runs at the head, but the checkout is not at %sXX' % head)` |
| `evidence_manifest.x_check__mutmut_88` | `print('%d evidence %s not hold for %s. Record the evidence again on the head, or see '` | `print('XX%d evidence %s not hold for %s. Record the evidence again on the head, or see XX'` |
| `evidence_manifest.x_check__mutmut_89` | `print('%d evidence %s not hold for %s. Record the evidence again on the head, or see '` | `print('%d evidence %s not hold for %s. record the evidence again on the head, or see '` |
| `evidence_manifest.x_check__mutmut_91` | `'spec/CONV-conventions.md#conv-307--evidence-manifest-and-its-freshness-check for '` | `'XXspec/CONV-conventions.md#conv-307--evidence-manifest-and-its-freshness-check for XX'` |
| `evidence_manifest.x_check__mutmut_92` | `'spec/CONV-conventions.md#conv-307--evidence-manifest-and-its-freshness-check for '` | `'spec/conv-conventions.md#conv-307--evidence-manifest-and-its-freshness-check for '` |
| `evidence_manifest.x_check__mutmut_93` | `'spec/CONV-conventions.md#conv-307--evidence-manifest-and-its-freshness-check for '` | `'SPEC/CONV-CONVENTIONS.MD#CONV-307--EVIDENCE-MANIFEST-AND-ITS-FRESHNESS-CHECK FOR '` |
| `evidence_manifest.x_check__mutmut_94` | `'what counts as a neutral change.'` | `'XXwhat counts as a neutral change.XX'` |
| `evidence_manifest.x_check__mutmut_95` | `'what counts as a neutral change.'` | `'WHAT COUNTS AS A NEUTRAL CHANGE.'` |
| `evidence_manifest.x_check__mutmut_107` | `print('every evidence entry holds for %s' % head)` | `print('XXevery evidence entry holds for %sXX' % head)` |
| `evidence_manifest.x_record_command__mutmut_22` | `raise EvidenceError('cannot start %s' % shlex.join(argv))` | `raise EvidenceError('XXcannot start %sXX' % shlex.join(argv))` |
| `evidence_manifest.x_record_command__mutmut_44` | `print('recorded %s: exit %d on %s' % (name, status, head))` | `print('XXrecorded %s: exit %d on %sXX' % (name, status, head))` |
| `evidence_manifest.x_record_ledger__mutmut_47` | `print('recorded %s: ledger run %s, arm %s, on %s' % (name, run, arm, commit))` | `print('XXrecorded %s: ledger run %s, arm %s, on %sXX' % (name, run, arm, commit))` |
| `evidence_manifest.x_main__mutmut_200` | `raise EvidenceError('record needs the command to run after --')` | `raise EvidenceError('XXrecord needs the command to run after --XX')` |
| `fail_before.x_parse_test__mutmut_6` | `raise EvidenceError('%s is not a Gradle task path of the form :<project>:<task>'` | `raise EvidenceError('XX%s is not a Gradle task path of the form :<project>:<task>XX'` |
| `fail_before.x_parse_test__mutmut_16` | `raise EvidenceError('%s names timed work (%s); the proof runs no timed work'` | `raise EvidenceError('XX%s names timed work (%s); the proof runs no timed workXX'` |
| `fail_before.x_parse_test__mutmut_19` | `% (task_path, ', '.join(timed)))` | `% (task_path, 'XX, XX'.join(timed)))` |
| `fail_before.x_parse_test__mutmut_31` | `raise EvidenceError('%s is not a test task: the name must end in test or Test'` | `raise EvidenceError('XX%s is not a test task: the name must end in test or TestXX'` |
| `fail_before.x_parse_test__mutmut_32` | `raise EvidenceError('%s is not a test task: the name must end in test or Test'` | `raise EvidenceError('%s is not a test task: the name must end in test or test'` |
| `fail_before.x_parse_test__mutmut_37` | `raise EvidenceError('settings.gradle includes no project %s' % project)` | `raise EvidenceError('XXsettings.gradle includes no project %sXX' % project)` |
| `fail_before.x_parse_test__mutmut_43` | `raise EvidenceError('%r is not a test filter: a class, a method or a pattern with *'` | `raise EvidenceError('XX%r is not a test filter: a class, a method or a pattern with *XX'` |
| `fail_before.x_read_results__mutmut_58` | `raise EvidenceError('%s is not a readable JUnit report' % report)` | `raise EvidenceError('XX%s is not a readable JUnit reportXX' % report)` |
| `fail_before.x_run_arm__mutmut_33` | `raise EvidenceError('cannot start %s: %s' % (command[0], error.strerror))` | `raise EvidenceError('XXcannot start %s: %sXX' % (command[0], error.strerror))` |
| `fail_before.x_heap_size__mutmut_21` | `raise EvidenceError('--heap must be a size such as 2g or 1536m')` | `raise EvidenceError('XX--heap must be a size such as 2g or 1536mXX')` |
| `fail_before.x_prove__mutmut_47` | `raise EvidenceError('the merge base of %s is the head: there is no change to prove'` | `raise EvidenceError('XXthe merge base of %s is the head: there is no change to proveXX'` |
| `fail_before.x_prove__mutmut_60` | `raise EvidenceError('the change touches no test source (a path under src/test): there '` | `raise EvidenceError('XXthe change touches no test source (a path under src/test): there XX'` |
| `fail_before.x_prove__mutmut_62` | `'is no regression test to prove')` | `'XXis no regression test to proveXX')` |
| `fail_before.x_prove__mutmut_63` | `'is no regression test to prove')` | `'IS NO REGRESSION TEST TO PROVE')` |
| `fail_before.x_prove__mutmut_154` | `print('%s %s: %s (head exit %s, base exit %s)' % (` | `print('XX%s %s: %s (head exit %s, base exit %s)XX' % (` |
| `fail_before.x_main__mutmut_79` | `print('::error::%s' % error)` | `print('XX::error::%sXX' % error)` |

## equivalent (command-line help text): 71

The argument parsers' descriptions, help texts and metavariables are not specified behaviour: rewording or dropping one leaves every exit status, every refusal and every written entry unchanged. What is specified - that each subcommand's options are required - is held by `FailClosedTest.test_every_required_option_is_required` and `test_the_scope_options_are_required_and_exclusive`, which assert that the command line names the missing option.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_main__mutmut_2` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=None)` |
| `evidence_manifest.x_main__mutmut_3` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split(None)[0])` |
| `evidence_manifest.x_main__mutmut_4` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split('XX\nXX')[0])` |
| `evidence_manifest.x_main__mutmut_5` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[1])` |
| `evidence_manifest.x_main__mutmut_16` | `check_command = commands.add_parser('check', help='judge the evidence against the head')` | `check_command = commands.add_parser('check', help=None)` |
| `evidence_manifest.x_main__mutmut_18` | `check_command = commands.add_parser('check', help='judge the evidence against the head')` | `check_command = commands.add_parser('check', )` |
| `evidence_manifest.x_main__mutmut_21` | `check_command = commands.add_parser('check', help='judge the evidence against the head')` | `check_command = commands.add_parser('check', help='XXjudge the evidence against the headXX')` |
| `evidence_manifest.x_main__mutmut_22` | `check_command = commands.add_parser('check', help='judge the evidence against the head')` | `check_command = commands.add_parser('check', help='JUDGE THE EVIDENCE AGAINST THE HEAD')` |
| `evidence_manifest.x_main__mutmut_27` | `scope.add_argument('--base-sha', help='the base commit of the pull request')` | `scope.add_argument('--base-sha', help=None)` |
| `evidence_manifest.x_main__mutmut_29` | `scope.add_argument('--base-sha', help='the base commit of the pull request')` | `scope.add_argument('--base-sha', )` |
| `evidence_manifest.x_main__mutmut_32` | `scope.add_argument('--base-sha', help='the base commit of the pull request')` | `scope.add_argument('--base-sha', help='XXthe base commit of the pull requestXX')` |
| `evidence_manifest.x_main__mutmut_33` | `scope.add_argument('--base-sha', help='the base commit of the pull request')` | `scope.add_argument('--base-sha', help='THE BASE COMMIT OF THE PULL REQUEST')` |
| `evidence_manifest.x_main__mutmut_36` | `scope.add_argument('--manifest', action='append', help='a manifest to judge')` | `scope.add_argument('--manifest', action='append', help=None)` |
| `evidence_manifest.x_main__mutmut_39` | `scope.add_argument('--manifest', action='append', help='a manifest to judge')` | `scope.add_argument('--manifest', action='append', )` |
| `evidence_manifest.x_main__mutmut_44` | `scope.add_argument('--manifest', action='append', help='a manifest to judge')` | `scope.add_argument('--manifest', action='append', help='XXa manifest to judgeXX')` |
| `evidence_manifest.x_main__mutmut_45` | `scope.add_argument('--manifest', action='append', help='a manifest to judge')` | `scope.add_argument('--manifest', action='append', help='A MANIFEST TO JUDGE')` |
| `evidence_manifest.x_main__mutmut_47` | `check_command.add_argument('--head', help='the head commit (default: HEAD)')` | `check_command.add_argument('--head', help=None)` |
| `evidence_manifest.x_main__mutmut_49` | `check_command.add_argument('--head', help='the head commit (default: HEAD)')` | `check_command.add_argument('--head', )` |
| `evidence_manifest.x_main__mutmut_52` | `check_command.add_argument('--head', help='the head commit (default: HEAD)')` | `check_command.add_argument('--head', help='XXthe head commit (default: HEAD)XX')` |
| `evidence_manifest.x_main__mutmut_53` | `check_command.add_argument('--head', help='the head commit (default: HEAD)')` | `check_command.add_argument('--head', help='the head commit (default: head)')` |
| `evidence_manifest.x_main__mutmut_54` | `check_command.add_argument('--head', help='the head commit (default: HEAD)')` | `check_command.add_argument('--head', help='THE HEAD COMMIT (DEFAULT: HEAD)')` |
| `evidence_manifest.x_main__mutmut_57` | `help='a results ledger to match ledger entries against')` | `help=None)` |
| `evidence_manifest.x_main__mutmut_60` | `help='a results ledger to match ledger entries against')` | `)` |
| `evidence_manifest.x_main__mutmut_64` | `help='a results ledger to match ledger entries against')` | `help='XXa results ledger to match ledger entries againstXX')` |
| `evidence_manifest.x_main__mutmut_65` | `help='a results ledger to match ledger entries against')` | `help='A RESULTS LEDGER TO MATCH LEDGER ENTRIES AGAINST')` |
| `evidence_manifest.x_main__mutmut_68` | `help='run the cheap commands again and compare their status')` | `help=None)` |
| `evidence_manifest.x_main__mutmut_71` | `help='run the cheap commands again and compare their status')` | `)` |
| `evidence_manifest.x_main__mutmut_76` | `help='run the cheap commands again and compare their status')` | `help='XXrun the cheap commands again and compare their statusXX')` |
| `evidence_manifest.x_main__mutmut_77` | `help='run the cheap commands again and compare their status')` | `help='RUN THE CHEAP COMMANDS AGAIN AND COMPARE THEIR STATUS')` |
| `evidence_manifest.x_main__mutmut_80` | `record_command_parser = commands.add_parser('record', help='run a command and record it')` | `record_command_parser = commands.add_parser('record', help=None)` |
| `evidence_manifest.x_main__mutmut_82` | `record_command_parser = commands.add_parser('record', help='run a command and record it')` | `record_command_parser = commands.add_parser('record', )` |
| `evidence_manifest.x_main__mutmut_85` | `record_command_parser = commands.add_parser('record', help='run a command and record it')` | `record_command_parser = commands.add_parser('record', help='XXrun a command and record itXX')` |
| `evidence_manifest.x_main__mutmut_86` | `record_command_parser = commands.add_parser('record', help='run a command and record it')` | `record_command_parser = commands.add_parser('record', help='RUN A COMMAND AND RECORD IT')` |
| `evidence_manifest.x_main__mutmut_103` | `help='mark the command cheap enough to run again')` | `help=None)` |
| `evidence_manifest.x_main__mutmut_106` | `help='mark the command cheap enough to run again')` | `)` |
| `evidence_manifest.x_main__mutmut_111` | `help='mark the command cheap enough to run again')` | `help='XXmark the command cheap enough to run againXX')` |
| `evidence_manifest.x_main__mutmut_112` | `help='mark the command cheap enough to run again')` | `help='MARK THE COMMAND CHEAP ENOUGH TO RUN AGAIN')` |
| `evidence_manifest.x_main__mutmut_121` | `ledger_parser = commands.add_parser('record-ledger', help='record a timed ledger run')` | `ledger_parser = commands.add_parser('record-ledger', help=None)` |
| `evidence_manifest.x_main__mutmut_123` | `ledger_parser = commands.add_parser('record-ledger', help='record a timed ledger run')` | `ledger_parser = commands.add_parser('record-ledger', )` |
| `evidence_manifest.x_main__mutmut_126` | `ledger_parser = commands.add_parser('record-ledger', help='record a timed ledger run')` | `ledger_parser = commands.add_parser('record-ledger', help='XXrecord a timed ledger runXX')` |
| `evidence_manifest.x_main__mutmut_127` | `ledger_parser = commands.add_parser('record-ledger', help='record a timed ledger run')` | `ledger_parser = commands.add_parser('record-ledger', help='RECORD A TIMED LEDGER RUN')` |
| `fail_before.x_main__mutmut_2` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=None)` |
| `fail_before.x_main__mutmut_3` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split(None)[0])` |
| `fail_before.x_main__mutmut_4` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split('XX\nXX')[0])` |
| `fail_before.x_main__mutmut_5` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[1])` |
| `fail_before.x_main__mutmut_7` | `parser.add_argument('--base', required=True, help='the target branch, as a ref or commit')` | `parser.add_argument('--base', required=None, help='the target branch, as a ref or commit')` |
| `fail_before.x_main__mutmut_8` | `parser.add_argument('--base', required=True, help='the target branch, as a ref or commit')` | `parser.add_argument('--base', required=True, help=None)` |
| `fail_before.x_main__mutmut_10` | `parser.add_argument('--base', required=True, help='the target branch, as a ref or commit')` | `parser.add_argument('--base', help='the target branch, as a ref or commit')` |
| `fail_before.x_main__mutmut_11` | `parser.add_argument('--base', required=True, help='the target branch, as a ref or commit')` | `parser.add_argument('--base', required=True, )` |
| `fail_before.x_main__mutmut_14` | `parser.add_argument('--base', required=True, help='the target branch, as a ref or commit')` | `parser.add_argument('--base', required=False, help='the target branch, as a ref or commit')` |
| `fail_before.x_main__mutmut_15` | `parser.add_argument('--base', required=True, help='the target branch, as a ref or commit')` | `parser.add_argument('--base', required=True, help='XXthe target branch, as a ref or commitXX')` |
| `fail_before.x_main__mutmut_16` | `parser.add_argument('--base', required=True, help='the target branch, as a ref or commit')` | `parser.add_argument('--base', required=True, help='THE TARGET BRANCH, AS A REF OR COMMIT')` |
| `fail_before.x_main__mutmut_19` | `help='the evidence manifest the entries are written into')` | `help=None)` |
| `fail_before.x_main__mutmut_22` | `help='the evidence manifest the entries are written into')` | `)` |
| `fail_before.x_main__mutmut_26` | `help='the evidence manifest the entries are written into')` | `help='XXthe evidence manifest the entries are written intoXX')` |
| `fail_before.x_main__mutmut_27` | `help='the evidence manifest the entries are written into')` | `help='THE EVIDENCE MANIFEST THE ENTRIES ARE WRITTEN INTO')` |
| `fail_before.x_main__mutmut_32` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `metavar=None, help='a test task path and a --tests filter')` |
| `fail_before.x_main__mutmut_33` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `metavar=('TASK', 'FILTER'), help=None)` |
| `fail_before.x_main__mutmut_38` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `help='a test task path and a --tests filter')` |
| `fail_before.x_main__mutmut_39` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `metavar=('TASK', 'FILTER'), )` |
| `fail_before.x_main__mutmut_46` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `metavar=('XXTASKXX', 'FILTER'), help='a test task path and a --tests filter')` |
| `fail_before.x_main__mutmut_47` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `metavar=('task', 'FILTER'), help='a test task path and a --tests filter')` |
| `fail_before.x_main__mutmut_48` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `metavar=('TASK', 'XXFILTERXX'), help='a test task path and a --tests filter')` |
| `fail_before.x_main__mutmut_49` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `metavar=('TASK', 'filter'), help='a test task path and a --tests filter')` |
| `fail_before.x_main__mutmut_50` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `metavar=('TASK', 'FILTER'), help='XXa test task path and a --tests filterXX')` |
| `fail_before.x_main__mutmut_51` | `metavar=('TASK', 'FILTER'), help='a test task path and a --tests filter')` | `metavar=('TASK', 'FILTER'), help='A TEST TASK PATH AND A --TESTS FILTER')` |
| `fail_before.x_main__mutmut_54` | `parser.add_argument('--heap', default='2g', help='the test JVM heap (default 2g)')` | `parser.add_argument('--heap', default='2g', help=None)` |
| `fail_before.x_main__mutmut_57` | `parser.add_argument('--heap', default='2g', help='the test JVM heap (default 2g)')` | `parser.add_argument('--heap', default='2g', )` |
| `fail_before.x_main__mutmut_62` | `parser.add_argument('--heap', default='2g', help='the test JVM heap (default 2g)')` | `parser.add_argument('--heap', default='2g', help='XXthe test JVM heap (default 2g)XX')` |
| `fail_before.x_main__mutmut_63` | `parser.add_argument('--heap', default='2g', help='the test JVM heap (default 2g)')` | `parser.add_argument('--heap', default='2g', help='the test jvm heap (default 2g)')` |
| `fail_before.x_main__mutmut_64` | `parser.add_argument('--heap', default='2g', help='the test JVM heap (default 2g)')` | `parser.add_argument('--heap', default='2g', help='THE TEST JVM HEAP (DEFAULT 2G)')` |

## equivalent (codec alias): 10

`'utf-8'` and `'UTF-8'` (and `'ascii'` and `'ASCII'`) name one codec: Python normalises a codec name before lookup, so the decoded text, the exception on bytes that do not decode, and the cost are identical for every input.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_git_bytes__mutmut_32` | `completed.stderr.decode('utf-8', 'replace').strip()))` | `completed.stderr.decode('UTF-8', 'replace').strip()))` |
| `evidence_manifest.x_git__mutmut_6` | `return git_bytes(root, *arguments).decode('utf-8')` | `return git_bytes(root, *arguments).decode('UTF-8')` |
| `evidence_manifest.x_blob_at__mutmut_33` | `mode, kind, object_id = meta.decode('ascii').split(' ')` | `mode, kind, object_id = meta.decode('ASCII').split(' ')` |
| `evidence_manifest.x_blob_at__mutmut_43` | `if kind != 'blob' or mode not in REGULAR_MODES or name.decode('utf-8') != path:` | `if kind != 'blob' or mode not in REGULAR_MODES or name.decode('UTF-8') != path:` |
| `evidence_manifest.x_parse_manifest__mutmut_5` | `manifest = json.loads(data.decode('utf-8'))` | `manifest = json.loads(data.decode('UTF-8'))` |
| `evidence_manifest.x_write_entries__mutmut_38` | `Path(path).write_text(manifest_text(manifest), encoding='utf-8')` | `Path(path).write_text(manifest_text(manifest), encoding='UTF-8')` |
| `evidence_manifest.x_comment_free_tokens__mutmut_8` | `return java_tokens(data.decode('utf-8'))` | `return java_tokens(data.decode('UTF-8'))` |
| `evidence_manifest.x_load_ledger__mutmut_15` | `text = Path(path).read_bytes().decode('utf-8')` | `text = Path(path).read_bytes().decode('UTF-8')` |
| `fail_before.x_project_directories__mutmut_8` | `text = (Path(root) / 'settings.gradle').read_text(encoding='utf-8')` | `text = (Path(root) / 'settings.gradle').read_text(encoding='UTF-8')` |
| `fail_before.x_starting_point__mutmut_23` | `name = branch.stdout.decode('utf-8').strip()` | `name = branch.stdout.decode('UTF-8').strip()` |

## equivalent (locale encoding): 3

Without an explicit encoding Python reads and writes text in the locale's encoding. A manifest is written by `json.dumps` with its default `ensure_ascii=True`, so its text is ASCII and every ASCII-compatible encoding writes the same bytes; `settings.gradle` is read only for `include(...)` and `projectDir` lines whose project names and paths the patterns restrict to ASCII, and the C locale is coerced to UTF-8 (PEP 538), so the patterns match the same lines.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_write_entries__mutmut_32` | `Path(path).write_text(manifest_text(manifest), encoding='utf-8')` | `Path(path).write_text(manifest_text(manifest), encoding=None)` |
| `evidence_manifest.x_write_entries__mutmut_34` | `Path(path).write_text(manifest_text(manifest), encoding='utf-8')` | `Path(path).write_text(manifest_text(manifest), )` |
| `fail_before.x_project_directories__mutmut_2` | `text = (Path(root) / 'settings.gradle').read_text(encoding='utf-8')` | `text = (Path(root) / 'settings.gradle').read_text(encoding=None)` |

## equivalent (character set): 3

The mutant adds `X` to a character set. In `_is_word` and `_is_operator`, `X` is already a word character by `isalnum()`, so neither predicate changes for any character. In `entry_id` the stripped characters gain `X`, but the stripped text was lowercased first and holds no `X`.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x__is_word__mutmut_3` | `return character.isalnum() or character in '_$'` | `return character.isalnum() or character in 'XX_$XX'` |
| `evidence_manifest.x__is_operator__mutmut_8` | `return len(token) == 1 and not _is_word(token) and token not in '"\''` | `return len(token) == 1 and not _is_word(token) and token not in 'XX"\'XX'` |
| `fail_before.x_entry_id__mutmut_19` | `return 'fail-before-' + re.sub(r'[^a-z0-9._]+', '-', words.lower()).strip('-')` | `return 'fail-before-' + re.sub(r'[^a-z0-9._]+', '-', words.lower()).strip('XX-XX')` |

## equivalent (git status letters and pathspecs): 7

`X` is git's *unknown* change class, which neither `git diff` between two commits nor `git status` reports, so adding `X` to a `--diff-filter` value or to the set of rename/copy status letters selects the same paths. The two `git rm` mutants replace the option `-q` or `-f` by an argument that does not begin with `-`, which git reads as a literal pathspec (`--literal-pathspecs`) that `--ignore-unmatch` ignores when no such path exists; the dropped option is equivalent as argued under *quiet* and *checkout*. The `ls-tree` mutant turns `--` into a second literal path `XX--XX` after `--end-of-options`, and only the first listed entry is read, whose name must equal the path asked for. This holds for every repository without a top-level file literally named `XX-qXX`, `XX-fXX` or `XX--XX`.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_blob_at__mutmut_21` | `listing = git_bytes(root, 'ls-tree', '-z', END_OF_OPTIONS, commit, '--', path).split(b'\0')[0]` | `listing = git_bytes(root, 'ls-tree', '-z', END_OF_OPTIONS, commit, 'XX--XX', path).split(b'\0')[0]` |
| `evidence_manifest.x_dirty_paths__mutmut_38` | `if status[0] in 'RC':` | `if status[0] in 'XXRCXX':` |
| `evidence_manifest.x_changed_manifests__mutmut_33` | `for path in changed_paths(root, merge_base, head, 'AM', EVIDENCE_DIRECTORY):` | `for path in changed_paths(root, merge_base, head, 'XXAMXX', EVIDENCE_DIRECTORY):` |
| `fail_before.x_test_source_changes__mutmut_10` | `written = [path for path in evidence_manifest.changed_paths(root, base, head, 'AMT')` | `written = [path for path in evidence_manifest.changed_paths(root, base, head, 'XXAMTXX')` |
| `fail_before.x_test_source_changes__mutmut_22` | `removed = [path for path in evidence_manifest.changed_paths(root, base, head, 'D')` | `removed = [path for path in evidence_manifest.changed_paths(root, base, head, 'XXDXX')` |
| `fail_before.x_apply_base__mutmut_54` | `evidence_manifest.git(root, 'rm', '-q', '-f', '--ignore-unmatch', '--', *removed)` | `evidence_manifest.git(root, 'rm', 'XX-qXX', '-f', '--ignore-unmatch', '--', *removed)` |
| `fail_before.x_apply_base__mutmut_56` | `evidence_manifest.git(root, 'rm', '-q', '-f', '--ignore-unmatch', '--', *removed)` | `evidence_manifest.git(root, 'rm', '-q', 'XX-fXX', '--ignore-unmatch', '--', *removed)` |

## equivalent (option terminator before validated values): 6

CONV-309 makes every revision that reaches git either a full commit ID that `require_commit` checked, a ref name or object name that `require_revision` allowed (none begins with `-`), a commit ID git itself printed, or an object ID read from `git ls-tree`; and every path is passed after `--end-of-options`, which already ends option parsing for `ls-tree`. So removing `--end-of-options` before such a value, or the `--` after it in `ls-tree`, changes how git would read a value that cannot occur: no input the contract admits reaches git differently. The terminator stays as the second of two independent defences that CONV-309 requires, and review, not a test, holds it in place.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_blob_at__mutmut_13` | `listing = git_bytes(root, 'ls-tree', '-z', END_OF_OPTIONS, commit, '--', path).split(b'\0')[0]` | `listing = git_bytes(root, 'ls-tree', '-z', commit, '--', path).split(b'\0')[0]` |
| `evidence_manifest.x_blob_at__mutmut_15` | `listing = git_bytes(root, 'ls-tree', '-z', END_OF_OPTIONS, commit, '--', path).split(b'\0')[0]` | `listing = git_bytes(root, 'ls-tree', '-z', END_OF_OPTIONS, commit, path).split(b'\0')[0]` |
| `evidence_manifest.x_blob_at__mutmut_53` | `return mode, git_bytes(root, 'cat-file', 'blob', END_OF_OPTIONS, object_id)` | `return mode, git_bytes(root, 'cat-file', 'blob', object_id)` |
| `evidence_manifest.x_changed_manifests__mutmut_17` | `merge_base = git(root, 'merge-base', END_OF_OPTIONS, base, head).strip()` | `merge_base = git(root, 'merge-base', base, head).strip()` |
| `evidence_manifest.x_changed_manifests__mutmut_55` | `git_bytes(root, 'show', END_OF_OPTIONS, head + ':' + path), path)))` | `git_bytes(root, 'show', head + ':' + path), path)))` |
| `fail_before.x_prove__mutmut_39` | `base = evidence_manifest.git(root, 'merge-base', evidence_manifest.END_OF_OPTIONS, base_ref,` | `base = evidence_manifest.git(root, 'merge-base', base_ref,` |

## equivalent (default of an unset state home): 1

When `XDG_STATE_HOME` is unset, its default is replaced by `$HOME/.local/state` because it is not an absolute path. The mutated default `XXXX` is not absolute either, so the same replacement happens.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_ledger_roots__mutmut_6` | `state = os.environ.get(STATE_VARIABLE, '')` | `state = os.environ.get(STATE_VARIABLE, 'XXXX')` |

## equivalent (git quiet flag): 4

Every git invocation goes through `git_bytes`, which captures its standard output and error and shows them only in the refusal of a failing call. `-q` silences progress lines of a successful `checkout` or `rm`, which are captured and discarded either way.

| Mutant | Original | Mutated |
|---|---|---|
| `fail_before.x_apply_base__mutmut_9` | `evidence_manifest.git(root, 'checkout', '-q', '-f', '--detach', base + PEEL)` | `evidence_manifest.git(root, 'checkout', '-f', '--detach', base + PEEL)` |
| `fail_before.x_apply_base__mutmut_29` | `evidence_manifest.git(root, 'checkout', '-q', head + PEEL, '--', *written)` | `evidence_manifest.git(root, 'checkout', head + PEEL, '--', *written)` |
| `fail_before.x_apply_base__mutmut_47` | `evidence_manifest.git(root, 'rm', '-q', '-f', '--ignore-unmatch', '--', *removed)` | `evidence_manifest.git(root, 'rm', '-f', '--ignore-unmatch', '--', *removed)` |
| `fail_before.x_prove__mutmut_120` | `evidence_manifest.git(root, 'checkout', '-q', '-f', origin)` | `evidence_manifest.git(root, 'checkout', '-f', origin)` |

## equivalent (checkout of the base): 3

`--detach` is implied: the argument is a peeled commit (`<sha>^{commit}`), which names no branch, and `git checkout` of a commit detaches. The `git rm` runs right after `checkout -f` of the base, so each path to remove is tracked at the base with index and working tree equal to it (CONV-308 refuses to start in a tree that differs from the head, and the removed paths are disjoint from the written ones): `-f` overrides no check that could fail, and `--ignore-unmatch` never applies, because a path the change deletes exists at the base by definition.

| Mutant | Original | Mutated |
|---|---|---|
| `fail_before.x_apply_base__mutmut_11` | `evidence_manifest.git(root, 'checkout', '-q', '-f', '--detach', base + PEEL)` | `evidence_manifest.git(root, 'checkout', '-q', '-f', base + PEEL)` |
| `fail_before.x_apply_base__mutmut_48` | `evidence_manifest.git(root, 'rm', '-q', '-f', '--ignore-unmatch', '--', *removed)` | `evidence_manifest.git(root, 'rm', '-q', '--ignore-unmatch', '--', *removed)` |
| `fail_before.x_apply_base__mutmut_49` | `evidence_manifest.git(root, 'rm', '-q', '-f', '--ignore-unmatch', '--', *removed)` | `evidence_manifest.git(root, 'rm', '-q', '-f', '--', *removed)` |

## equivalent (unspecified diagnostic on an inherited stream): 3

Without `capture_output` the `git cat-file -e` probe for a commit that is not in the clone prints git's own `fatal: Not a valid object name ...` line to the inherited standard error before the check's refusal. The exit status, the refusal and its wording are unchanged; CONV-307 specifies the refusal's content, not the absence of other diagnostic lines, so this is unspecified wording on another stream.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_require_commit__mutmut_5` | `value + PEEL], capture_output=True)` | `value + PEEL], capture_output=None)` |
| `evidence_manifest.x_require_commit__mutmut_7` | `value + PEEL], capture_output=True)` | `value + PEEL], )` |
| `evidence_manifest.x_require_commit__mutmut_18` | `value + PEEL], capture_output=True)` | `value + PEEL], capture_output=False)` |

## equivalent (unreachable error of `is_ancestor`): 15

`is_ancestor` is called only with two commits that `require_commit` has proven to be commits of the clone, and `git merge-base --is-ancestor` then exits 0 or 1 and prints nothing. Capturing its output and the error raised for any other status are therefore never observable for an input the contract admits.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_is_ancestor__mutmut_3` | `END_OF_OPTIONS, older, newer], capture_output=True)` | `END_OF_OPTIONS, older, newer], capture_output=None)` |
| `evidence_manifest.x_is_ancestor__mutmut_5` | `END_OF_OPTIONS, older, newer], capture_output=True)` | `END_OF_OPTIONS, older, newer], )` |
| `evidence_manifest.x_is_ancestor__mutmut_15` | `END_OF_OPTIONS, older, newer], capture_output=True)` | `END_OF_OPTIONS, older, newer], capture_output=False)` |
| `evidence_manifest.x_is_ancestor__mutmut_19` | `raise EvidenceError('git merge-base --is-ancestor failed: %s' % completed.stderr.decode('utf-8', 'replace').strip())` | `raise EvidenceError(None)` |
| `evidence_manifest.x_is_ancestor__mutmut_20` | `raise EvidenceError('git merge-base --is-ancestor failed: %s' % completed.stderr.decode('utf-8', 'replace').strip())` | `raise EvidenceError('git merge-base --is-ancestor failed: %s' / completed.stderr.decode('utf-8', 'replace').strip())` |
| `evidence_manifest.x_is_ancestor__mutmut_21` | `raise EvidenceError('git merge-base --is-ancestor failed: %s'` | `raise EvidenceError('XXgit merge-base --is-ancestor failed: %sXX'` |
| `evidence_manifest.x_is_ancestor__mutmut_22` | `raise EvidenceError('git merge-base --is-ancestor failed: %s'` | `raise EvidenceError('GIT MERGE-BASE --IS-ANCESTOR FAILED: %S'` |
| `evidence_manifest.x_is_ancestor__mutmut_23` | `% completed.stderr.decode('utf-8', 'replace').strip())` | `% completed.stderr.decode(None, 'replace').strip())` |
| `evidence_manifest.x_is_ancestor__mutmut_24` | `% completed.stderr.decode('utf-8', 'replace').strip())` | `% completed.stderr.decode('utf-8', None).strip())` |
| `evidence_manifest.x_is_ancestor__mutmut_25` | `% completed.stderr.decode('utf-8', 'replace').strip())` | `% completed.stderr.decode('replace').strip())` |
| `evidence_manifest.x_is_ancestor__mutmut_26` | `% completed.stderr.decode('utf-8', 'replace').strip())` | `% completed.stderr.decode('utf-8', ).strip())` |
| `evidence_manifest.x_is_ancestor__mutmut_27` | `% completed.stderr.decode('utf-8', 'replace').strip())` | `% completed.stderr.decode('XXutf-8XX', 'replace').strip())` |
| `evidence_manifest.x_is_ancestor__mutmut_28` | `% completed.stderr.decode('utf-8', 'replace').strip())` | `% completed.stderr.decode('UTF-8', 'replace').strip())` |
| `evidence_manifest.x_is_ancestor__mutmut_29` | `% completed.stderr.decode('utf-8', 'replace').strip())` | `% completed.stderr.decode('utf-8', 'XXreplaceXX').strip())` |
| `evidence_manifest.x_is_ancestor__mutmut_30` | `% completed.stderr.decode('utf-8', 'replace').strip())` | `% completed.stderr.decode('utf-8', 'REPLACE').strip())` |

## equivalent (status parsing): 3

`-z` implies `--porcelain=v1` when no other format is given (git-status(1)). An empty field occurs only as the last element after the final NUL, so `continue` and `break` both end the loop there. The status is two letters and a space, and only its first letter is read, so slicing three characters reads the same letter.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_dirty_paths__mutmut_9` | `output = git(root, 'status', '--porcelain=v1', '-z', '--untracked-files=all')` | `output = git(root, 'status', '-z', '--untracked-files=all')` |
| `evidence_manifest.x_dirty_paths__mutmut_32` | `continue` | `break` |
| `evidence_manifest.x_dirty_paths__mutmut_34` | `status, path = field[:2], field[3:]` | `status, path = field[:3], field[3:]` |

## equivalent (ls-tree field split): 1

`git ls-tree` separates mode, type and object ID by single spaces, and none of the three holds whitespace, so `split(' ')` and `split()` return the same three fields.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_blob_at__mutmut_30` | `mode, kind, object_id = meta.decode('ascii').split(' ')` | `mode, kind, object_id = meta.decode('ascii').split(None)` |

## equivalent (search bounds): 5

A comment end is searched from inside the comment, at least two characters past its start, so `find` returns `-1` or a position of at least 2: `< 0`, `<= 0` and `< 1` agree on every result it can return. In `is_test_source` the extra indices give slices shorter than two components, which never equal the pair `src/test`.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x__comment_end__mutmut_15` | `return len(text) if end < 0 else end` | `return len(text) if end <= 0 else end` |
| `evidence_manifest.x__comment_end__mutmut_16` | `return len(text) if end < 0 else end` | `return len(text) if end < 1 else end` |
| `evidence_manifest.x__comment_end__mutmut_28` | `return None if end < 0 else end + 2` | `return None if end <= 0 else end + 2` |
| `evidence_manifest.x__comment_end__mutmut_29` | `return None if end < 0 else end + 2` | `return None if end < 1 else end + 2` |
| `fail_before.x_is_test_source__mutmut_10` | `return any(parts[index:index + 2] == list(TEST_SOURCE) for index in range(len(parts) - 1))` | `return any(parts[index:index + 2] == list(TEST_SOURCE) for index in range(len(parts) + 1))` |

## equivalent (text block opening): 1

Java requires the opening `"""` of a text block to be followed by optional spaces and a line terminator, so the character the mutant skips is whitespace: never an escape and never the start of the closing delimiter. A text block that breaks this rule does not compile, and both sides of a judged change are then lexed alike.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x__token_end__mutmut_14` | `return _literal_end(text, index + 3, '"""')` | `return _literal_end(text, index + 4, '"""')` |

## equivalent (lexer constants): 6

The separator token kept between two operator characters, and the text a Python logical newline is normalised to, are constants compared only with the same constants of the other side, so any value distinguishes the same token sequences. The initial `separated` flag is read only when an earlier token exists, and is reset after the first token, so its initial value never matters; `None` and `False` are equally falsy.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_java_tokens__mutmut_5` | `separated = False` | `separated = None` |
| `evidence_manifest.x_java_tokens__mutmut_6` | `separated = False` | `separated = True` |
| `evidence_manifest.x_java_tokens__mutmut_53` | `tokens.append(' ')` | `tokens.append(None)` |
| `evidence_manifest.x_java_tokens__mutmut_54` | `tokens.append(' ')` | `tokens.append('XX XX')` |
| `evidence_manifest.x_java_tokens__mutmut_56` | `separated = False` | `separated = None` |
| `evidence_manifest.x_python_tokens__mutmut_9` | `text = '' if token.type == tokenize.NEWLINE else token.string` | `text = 'XXXX' if token.type == tokenize.NEWLINE else token.string` |

## equivalent (unused neutral count): 2

The neutral-path count of `freshness` is printed only for a fresh entry produced on another commit. When the commit is the head the verdict is `fresh (the head)` without a count, and when an entry is stale the count is not printed, so adding the stale paths changes no output for any input.

| Mutant | Original | Mutated |
|---|---|---|
| `evidence_manifest.x_freshness__mutmut_2` | `return [], 0` | `return [], 1` |
| `evidence_manifest.x_freshness__mutmut_20` | `return stale, len(paths) - len(stale)` | `return stale, len(paths) + len(stale)` |

## equivalent (empty-input guards): 3

`shlex.split` of a blank limiter value returns an empty list, `glob` in a missing directory yields nothing, and `git symbolic-ref -q` fails exactly when it prints no name (a detached head), so each guard's other arm returns the same value.

| Mutant | Original | Mutated |
|---|---|---|
| `fail_before.x_limiter_prefix__mutmut_8` | `return shlex.split(value) if value.strip() else []` | `return shlex.split(value) if (value.strip()) or True else []` |
| `fail_before.x_read_results__mutmut_3` | `reports = sorted(Path(directory).glob('TEST-*.xml')) if Path(directory).is_dir() else []` | `reports = sorted(Path(directory).glob('TEST-*.xml')) if (Path(directory).is_dir()) or True else []` |
| `fail_before.x_starting_point__mutmut_26` | `return name if branch.returncode == 0 and name else evidence_manifest.head_commit(root) + PEEL` | `return name if branch.returncode == 0 or name else evidence_manifest.head_commit(root) + PEEL` |
