# Mutation dispositions of the PR mutation reporter (mutmut)

Self-mutation record for [`pr_mutation.py`](../pr_mutation.py), kept by the same rules as
the Java lane ([CONV-103](../../../spec/CONV-conventions.md#conv-103--specification-before-implementation),
[CONV-201](../../../spec/CONV-conventions.md#conv-201--mutation-disposition-record)): every
surviving mutant on a line this change wrote is killed by a behaviour test, removed with
code that had no observable effect, or listed below as equivalent with its reason. Tests
were never written to kill a mutant for its own sake.

## The rule the lane applies to its own results

[CONV-202](../../../spec/CONV-conventions.md#conv-202--pr-mutation-verdict-with-dispositions) says which
results fail a pull request.
[CONV-208](../../../spec/CONV-conventions.md#conv-208--a-mutation-result-that-decides-is-confirmed-alone) and
[CONV-209](../../../spec/CONV-conventions.md#conv-209--a-refused-download-is-repeated-before-the-analysis-fails)
say when a result may decide at all:

1. **A result that decides is confirmed alone.** A fault that survives without an entry, and a fault
   with an `equivalent` entry that is reported killed, runs exactly once more, in a fresh test JVM
   that runs no other fault. Only that second result counts. Both results are in the artifact and in
   the summary. Every other fault keeps its first result and does not run again.
2. **A confirmation that cannot run is an error, never a pass.** No second result, or one that is
   neither killed nor survived, leaves the part in error, with the fault named.
3. **What the lane cannot see.** A fault that is killed only by what an earlier fault left in the
   process, and that has no entry, still counts as killed.
4. **A refused download is repeated.** A part that fails before PIT starts because a repository
   answers 429 or 5xx tries again after growing pauses, 10 minutes in all at most. Any other failure
   fails at once.

`test_pr_mutation_confirmation.py` holds one planted case for each of 1, 2 and 4.

## The record of the first round

Run: mutmut 3.8.1 on commit `90e275f5c5c714cef13bb308c60457509fc630b2` against `test_pr_mutation*.py` (`source_paths =
pr_mutation.py`). Totals for the whole script: 3826 mutants, 3388 killed, 438 survived, 0 without a covering test.
170 survivors sit on lines this change wrote and are listed here; the other 268 sit on lines it did not change and are advisory debt, as
in the Java lane. Mutant names are mutmut's and are valid for the commit above only.

Reproduce: copy `pr_mutation.py` and `tests/` into a scratch project with
`[mutmut] source_paths = pr_mutation.py`, place `.github/` and `bundles/` two levels
above the copied script (the tests read the repository files from there), and run
`mutmut run`.

## Review correction: behavioral evidence only

The totals above describe the historical run, not verification of the reviewed revision.
The former `test_two_out_of_lane_entries_resolve_declared_tests_once` asserted an internal
helper call count. That assertion has been withdrawn and replaced by exit status, both
`accepted` states, both emitted disposition records and both summary entries. No listed
survivor disposition cites that assertion. Any historical kill that depended solely on the
call-count assertion is **unresolved**, not a behavioral kill or an equivalence proof;
the historical aggregate cannot establish that classification without replaying its mutants.
The private `merge_base_file` call-argument assertion in the select CLI test has also been
withdrawn. Its replacement reads the emitted manifest from a real divergent Git history,
where the common ancestor, base tip and PR head contain different dispositions. Any kill
supported solely by the former call-argument assertion is likewise **unresolved**; none of
the listed survivor dispositions cites it.

The review regressions also enforce declared Java/Kotlin main-class ownership (including
file facades), candidates from every remap tier, and rejection of creation, deletion and
rename patches by both the evidence validator and the counterfactual runner. Targeted
mutations and pre-fix replay are recorded in the [review write-up](../../../docs/postmortems/pr-mutation-disposition-review.md).

## equivalent (wording): 142

CONV-202 and CONV-203 fix what this text must carry (entry position, violated rule, resolving action, counts, kind, helper command); headings, help texts and helper output layout are not specified. The mutant changes only wording, letter case, blank lines or adds an `XX` decoration, keeping every specified element, so no specified behaviour differs.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_read_report__mutmut_54` | 465 | changed['failing'] = [{'mutant': value, 'reason': 'no disposition entry'} | changed['failing'] = [{'mutant': value, 'reason': 'XXno disposition entryXX'} |
| `x_read_report__mutmut_55` | 465 | changed['failing'] = [{'mutant': value, 'reason': 'no disposition entry'} | changed['failing'] = [{'mutant': value, 'reason': 'NO DISPOSITION ENTRY'} |
| `x_evidence_problems__mutmut_2` | 567 | return [''evidence' must be a table'] | return ['XX'evidence' must be a tableXX'] |
| `x_evidence_problems__mutmut_8` | 570 | problems.append(''evidence' must have exactly the fields ' | problems.append('XX'evidence' must have exactly the fields XX' |
| `x_evidence_problems__mutmut_11` | 571 | + ', '.join(sorted(EVIDENCE_FIELDS))) | + 'XX, XX'.join(sorted(EVIDENCE_FIELDS))) |
| `x_evidence_problems__mutmut_38` | 583 | problems.append(''evidence.command' must be a non-empty list of non-empty strings') | problems.append('XX'evidence.command' must be a non-empty list of non-empty stringsXX') |
| `x_evidence_problems__mutmut_50` | 585 | problems.append(''evidence.baseline_exit' must be 0: the test passes without the mutant') | problems.append('XX'evidence.baseline_exit' must be 0: the test passes without the mutantXX') |
| `x_evidence_problems__mutmut_62` | 587 | problems.append(''evidence.injected_exit' must be a non-zero integer: the mutant fails the test') | problems.append('XX'evidence.injected_exit' must be a non-zero integer: the mutant fails the testXX') |
| `x_evidence_problems__mutmut_79` | 591 | problems.append(''evidence.sources' must be a non-empty array of tables') | problems.append('XX'evidence.sources' must be a non-empty array of tablesXX') |
| `x_evidence_problems__mutmut_99` | 598 | problems.append('each 'evidence.sources' entry needs exactly 'path' and a lowercase ' | problems.append('XXeach 'evidence.sources' entry needs exactly 'path' and a lowercase XX' |
| `x_evidence_problems__mutmut_101` | 599 | 'hexadecimal SHA-256 'sha256'') | 'XXhexadecimal SHA-256 'sha256'XX') |
| `x_evidence_problems__mutmut_102` | 599 | 'hexadecimal SHA-256 'sha256'') | 'hexadecimal sha-256 'sha256'') |
| `x_evidence_problems__mutmut_103` | 599 | 'hexadecimal SHA-256 'sha256'') | 'HEXADECIMAL SHA-256 'SHA256'') |
| `x_evidence_problems__mutmut_116` | 607 | problems.append(''evidence.sources' must hash each file the patch touches exactly once') | problems.append('XX'evidence.sources' must hash each file the patch touches exactly onceXX') |
| `x_entry_problems__mutmut_7` | 615 | return [f''kind' must be one of {", ".join(KINDS)}, not {kind!r}'] | return [f''kind' must be one of {"XX, XX".join(KINDS)}, not {kind!r}'] |
| `x_entry_problems__mutmut_17` | 619 | problems.append('missing field(s): ' + ', '.join(sorted(missing))) | problems.append('missing field(s): ' + 'XX, XX'.join(sorted(missing))) |
| `x_entry_problems__mutmut_24` | 621 | problems.append('unknown field(s): ' + ', '.join(sorted(unknown))) | problems.append('unknown field(s): ' + 'XX, XX'.join(sorted(unknown))) |
| `x_entry_problems__mutmut_66` | 633 | problems.append(''description' must be exact text without pattern or control characters') | problems.append('XX'description' must be exact text without pattern or control charactersXX') |
| `x_entry_problems__mutmut_82` | 637 | problems.append(''indexes' must be a non-empty list of non-negative integers') | problems.append('XX'indexes' must be a non-empty list of non-negative integersXX') |
| `x_entry_problems__mutmut_103` | 640 | problems.append(''checked_at' must be a full lowercase hexadecimal commit ID') | problems.append('XX'checked_at' must be a full lowercase hexadecimal commit IDXX') |
| `x_entry_problems__mutmut_104` | 640 | problems.append(''checked_at' must be a full lowercase hexadecimal commit ID') | problems.append(''checked_at' must be a full lowercase hexadecimal commit id') |
| `x_entry_problems__mutmut_139` | 652 | problems.append(''test' must be '<binary test class name>#<method name>'') | problems.append('XX'test' must be '<binary test class name>#<method name>'XX') |
| `x_parse_dispositions__mutmut_12` | 667 | + ', '.join(sorted(document.keys() - {'mutant'}))] | + ', '.join(sorted(document.keys() - {'XXmutantXX'}))] |
| `x_parse_dispositions__mutmut_13` | 667 | + ', '.join(sorted(document.keys() - {'mutant'}))] | + ', '.join(sorted(document.keys() - {'MUTANT'}))] |
| `x_parse_dispositions__mutmut_9` | 667 | + ', '.join(sorted(document.keys() - {'mutant'}))] | + 'XX, XX'.join(sorted(document.keys() - {'mutant'}))] |
| `x_load_associations__mutmut_27` | 749 | errors.append(f'association {name}: {", ".join(absent)} not declared in the tests of ' | errors.append(f'association {name}: {"XX, XX".join(absent)} not declared in the tests of ' |
| `x_judge_entry__mutmut_60` | 847 | return 'superseded', 'an in-lane test now detects this mutant; delete the entry' | return 'superseded', 'XXan in-lane test now detects this mutant; delete the entryXX' |
| `x_judge_entry__mutmut_61` | 847 | return 'superseded', 'an in-lane test now detects this mutant; delete the entry' | return 'superseded', 'AN IN-LANE TEST NOW DETECTS THIS MUTANT; DELETE THE ENTRY' |
| `x_judge_entry__mutmut_91` | 853 | + (' and re-run the counterfactual' if entry['kind'] == 'killed-out-of-lane' else '') | + ('XX and re-run the counterfactualXX' if entry['kind'] == 'killed-out-of-lane' else '') |
| `x_judge_entry__mutmut_98` | 853 | + (' and re-run the counterfactual' if entry['kind'] == 'killed-out-of-lane' else '') | + (' and re-run the counterfactual' if entry['kind'] == 'killed-out-of-lane' else 'XXXX') |
| `x_judge_entry__mutmut_99` | 854 | + ', then update the entry, at least 'checked_at'' | + 'XX, then update the entry, at least 'checked_at'XX' |
| `x_judge_entry__mutmut_103` | 855 | + ('' if mutant else '; no reported mutant matches it any more, so ' + REMAP_HINT)) | + ('XXXX' if mutant else '; no reported mutant matches it any more, so ' + REMAP_HINT)) |
| `x_judge_entry__mutmut_105` | 855 | + ('' if mutant else '; no reported mutant matches it any more, so ' + REMAP_HINT)) | + ('' if mutant else 'XX; no reported mutant matches it any more, so XX' + REMAP_HINT)) |
| `x_judge_entry__mutmut_106` | 855 | + ('' if mutant else '; no reported mutant matches it any more, so ' + REMAP_HINT)) | + ('' if mutant else '; NO REPORTED MUTANT MATCHES IT ANY MORE, SO ' + REMAP_HINT)) |
| `x_judge_entry__mutmut_132` | 862 | return 'advisory', 'disposes of an unchanged-line survivor; advisory only' | return 'advisory', 'XXdisposes of an unchanged-line survivor; advisory onlyXX' |
| `x_judge_entry__mutmut_133` | 862 | return 'advisory', 'disposes of an unchanged-line survivor; advisory only' | return 'advisory', 'DISPOSES OF AN UNCHANGED-LINE SURVIVOR; ADVISORY ONLY' |
| `x_judge_entry__mutmut_153` | 872 | where = ("not in this run's sample of its class" if complete is not None | where = ("XXnot in this run's sample of its classXX" if complete is not None |
| `x_judge_entry__mutmut_156` | 873 | else 'its class was not mutated in this run') | else 'XXits class was not mutated in this runXX') |
| `x_judge_entry__mutmut_167` | 879 | return 'not judged', 'no reported mutant matches; its class was not mutated in this run' | return 'not judged', 'XXno reported mutant matches; its class was not mutated in this runXX' |
| `x_judge_entry__mutmut_171` | 880 | return 'out of scope', 'class not mutated in this run' | return 'out of scope', 'XXclass not mutated in this runXX' |
| `x_judge_entry__mutmut_172` | 880 | return 'out of scope', 'class not mutated in this run' | return 'out of scope', 'CLASS NOT MUTATED IN THIS RUN' |
| `x_apply_dispositions__mutmut_79` | 938 | reason = ('NO_COVERAGE is never dispositioned: test the specified behaviour that ' | reason = ('XXNO_COVERAGE is never dispositioned: test the specified behaviour that XX' |
| `x_apply_dispositions__mutmut_80` | 938 | reason = ('NO_COVERAGE is never dispositioned: test the specified behaviour that ' | reason = ('no_coverage is never dispositioned: test the specified behaviour that ' |
| `x_apply_dispositions__mutmut_82` | 939 | 'needs this code, remove code with no specified behaviour, or associate ' | 'XXneeds this code, remove code with no specified behaviour, or associate XX' |
| `x_apply_dispositions__mutmut_83` | 939 | 'needs this code, remove code with no specified behaviour, or associate ' | 'NEEDS THIS CODE, REMOVE CODE WITH NO SPECIFIED BEHAVIOUR, OR ASSOCIATE ' |
| `x_apply_dispositions__mutmut_84` | 940 | 'the existing tests that cover it (CONV-202, CONV-204)') | 'XXthe existing tests that cover it (CONV-202, CONV-204)XX') |
| `x_apply_dispositions__mutmut_85` | 940 | 'the existing tests that cover it (CONV-202, CONV-204)') | 'the existing tests that cover it (conv-202, conv-204)') |
| `x_apply_dispositions__mutmut_86` | 940 | 'the existing tests that cover it (CONV-202, CONV-204)') | 'THE EXISTING TESTS THAT COVER IT (CONV-202, CONV-204)') |
| `x_format_verdict__mutmut_41` | 971 | '', f"Otherwise detected: {changed['detected'] - changed['killed']}. " | 'XXXX', f"Otherwise detected: {changed['detected'] - changed['killed']}. " |
| `x_format_verdict__mutmut_47` | 974 | f"Failing: {len(failing)}.", ''] | f"Failing: {len(failing)}.", 'XXXX'] |
| `x_format_verdict__mutmut_49` | 976 | lines.extend(['Failing mutants on changed lines (these decide the outcome; ' | lines.extend(['XXFailing mutants on changed lines (these decide the outcome; XX' |
| `x_format_verdict__mutmut_52` | 977 | 'every one is in 'results.json'):', '']) | 'XXevery one is in 'results.json'):XX', '']) |
| `x_format_verdict__mutmut_53` | 977 | 'every one is in 'results.json'):', '']) | 'EVERY ONE IS IN 'RESULTS.JSON'):', '']) |
| `x_format_verdict__mutmut_54` | 977 | 'every one is in 'results.json'):', '']) | 'every one is in 'results.json'):', 'XXXX']) |
| `x_format_verdict__mutmut_69` | 983 | for title, values in (('Dispositioned as equivalent', equivalent), | for title, values in (('XXDispositioned as equivalentXX', equivalent), |
| `x_format_verdict__mutmut_70` | 983 | for title, values in (('Dispositioned as equivalent', equivalent), | for title, values in (('dispositioned as equivalent', equivalent), |
| `x_format_verdict__mutmut_71` | 983 | for title, values in (('Dispositioned as equivalent', equivalent), | for title, values in (('DISPOSITIONED AS EQUIVALENT', equivalent), |
| `x_format_verdict__mutmut_76` | 986 | lines.extend([f'{title}:', '']) | lines.extend([f'{title}:', 'XXXX']) |
| `x_format_verdict__mutmut_106` | 992 | else '') | else 'XXXX') |
| `x_format_verdict__mutmut_108` | 994 | lines.append('') | lines.append('XXXX') |
| `x_format_dispositions__mutmut_3` | 1039 | lines = ['## Mutation dispositions', '', | lines = ['XX## Mutation dispositionsXX', '', |
| `x_format_dispositions__mutmut_6` | 1039 | lines = ['## Mutation dispositions', '', | lines = ['## Mutation dispositions', 'XXXX', |
| `x_format_dispositions__mutmut_19` | 1043 | ''] | 'XXXX'] |
| `x_format_dispositions__mutmut_25` | 1045 | lines.extend([f"'{dispositions['file']}' is invalid; no entry applies:", '']) | lines.extend([f"'{dispositions['file']}' is invalid; no entry applies:", 'XXXX']) |
| `x_format_dispositions__mutmut_33` | 1047 | lines.append('') | lines.append('XXXX') |
| `x_format_dispositions__mutmut_40` | 1050 | lines.extend(['### Added entries: review each claim (CONV-203)', '']) | lines.extend(['XX### Added entries: review each claim (CONV-203)XX', '']) |
| `x_format_dispositions__mutmut_43` | 1050 | lines.extend(['### Added entries: review each claim (CONV-203)', '']) | lines.extend(['### Added entries: review each claim (CONV-203)', 'XXXX']) |
| `x_format_dispositions__mutmut_53` | 1052 | test = f" \| test {escape(record['test'])}" if record.get('test') else '' | test = f" \| test {escape(record['test'])}" if record.get('test') else 'XXXX' |
| `x_format_dispositions__mutmut_69` | 1056 | lines.append('') | lines.append('XXXX') |
| `x_format_dispositions__mutmut_76` | 1059 | lines.extend(['### Entries that fail this run', '']) | lines.extend(['XX### Entries that fail this runXX', '']) |
| `x_format_dispositions__mutmut_79` | 1059 | lines.extend(['### Entries that fail this run', '']) | lines.extend(['### Entries that fail this run', 'XXXX']) |
| `x_format_dispositions__mutmut_89` | 1062 | lines.append('') | lines.append('XXXX') |
| `x_format_dispositions__mutmut_105` | 1066 | lines.extend(['### Reported entries (not failing)', '']) | lines.extend(['XX### Reported entries (not failing)XX', '']) |
| `x_format_dispositions__mutmut_108` | 1066 | lines.extend(['### Reported entries (not failing)', '']) | lines.extend(['### Reported entries (not failing)', 'XXXX']) |
| `x_format_dispositions__mutmut_118` | 1069 | lines.append('') | lines.append('XXXX') |
| `x_format_dispositions__mutmut_123` | 1071 | lines.extend([f"'{ASSOCIATIONS_FILE}' is invalid; no association applies:", '']) | lines.extend([f"'{ASSOCIATIONS_FILE}' is invalid; no association applies:", 'XXXX']) |
| `x_format_dispositions__mutmut_131` | 1073 | lines.append('') | lines.append('XXXX') |
| `x_format_summary__mutmut_6` | 1079 | 'Blocking criterion: undetected mutants on the lines this pull request changed, ' | 'XXBlocking criterion: undetected mutants on the lines this pull request changed, XX' |
| `x_format_summary__mutmut_7` | 1079 | 'Blocking criterion: undetected mutants on the lines this pull request changed, ' | 'blocking criterion: undetected mutants on the lines this pull request changed, ' |
| `x_format_summary__mutmut_8` | 1079 | 'Blocking criterion: undetected mutants on the lines this pull request changed, ' | 'BLOCKING CRITERION: UNDETECTED MUTANTS ON THE LINES THIS PULL REQUEST CHANGED, ' |
| `x_format_summary__mutmut_10` | 1080 | 'unless a reviewed disposition accepts them (CONV-202). ' | 'unless a reviewed disposition accepts them (conv-202). ' |
| `x_format_summary__mutmut_11` | 1080 | 'unless a reviewed disposition accepts them (CONV-202). ' | 'UNLESS A REVIEWED DISPOSITION ACCEPTS THEM (CONV-202). ' |
| `x_format_summary__mutmut_9` | 1080 | 'unless a reviewed disposition accepts them (CONV-202). ' | 'XXunless a reviewed disposition accepts them (CONV-202). XX' |
| `x_read_selection__mutmut_31` | 1260 | raise ValueError('selection.json carries a malformed dispositions_base') | raise ValueError('XXselection.json carries a malformed dispositions_baseXX') |
| `x_check_dispositions__mutmut_128` | 1350 | return failing, '\n'.join(lines_out) | return failing, 'XX\nXX'.join(lines_out) |
| `x_remap_candidates__mutmut_20` | 1358 | tiers = (('same method, other instruction indexes', | tiers = (('XXsame method, other instruction indexesXX', |
| `x_remap_candidates__mutmut_26` | 1360 | ('renamed method of the same class', lambda candidate: candidate[0] == identity[0]), | ('XXrenamed method of the same classXX', lambda candidate: candidate[0] == identity[0]), |
| `x_remap_candidates__mutmut_32` | 1361 | ('same method name and descriptor in another class', | ('XXsame method name and descriptor in another classXX', |
| `x_remap_dispositions__mutmut_32` | 1384 | + (f'{len(matches)} candidate(s), {label}:' if label else 'no candidate')) | + (f'{len(matches)} candidate(s), {label}:' if label else 'XXno candidateXX')) |
| `x_remap_dispositions__mutmut_40` | 1387 | same = ', same instruction indexes' if indexes == identity_of(entry)[4] else '' | same = 'XX, same instruction indexesXX' if indexes == identity_of(entry)[4] else '' |
| `x_remap_dispositions__mutmut_45` | 1387 | same = ', same instruction indexes' if indexes == identity_of(entry)[4] else '' | same = ', same instruction indexes' if indexes == identity_of(entry)[4] else 'XXXX' |
| `x_counterfactual__mutmut_3` | 1427 | raise CounterfactualError('no test command given after '--'') | raise CounterfactualError('XXno test command given after '--'XX') |
| `x_counterfactual__mutmut_39` | 1445 | raise CounterfactualError('the patch does not apply to the working tree') | raise CounterfactualError('XXthe patch does not apply to the working treeXX') |
| `x_counterfactual__mutmut_67` | 1453 | + ', '.join(paths) + ' from version control before ' | + 'XX, XX'.join(paths) + ' from version control before ' |
| `x_counterfactual__mutmut_70` | 1454 | 'continuing') | 'XXcontinuingXX') |
| `x_counterfactual__mutmut_71` | 1454 | 'continuing') | 'CONTINUING') |
| `x_counterfactual__mutmut_75` | 1456 | raise CounterfactualError('the test passes with the mutant injected; it does not detect ' | raise CounterfactualError('XXthe test passes with the mutant injected; it does not detect XX' |
| `x_counterfactual__mutmut_77` | 1457 | 'this mutant') | 'XXthis mutantXX') |
| `x_counterfactual__mutmut_78` | 1457 | 'this mutant') | 'THIS MUTANT') |
| `x_counterfactual__mutmut_97` | 1461 | 'failure': '\n'.join(output[-FAILURE_EXCERPT_LINES:]) or '(no output)', | 'failure': '\n'.join(output[-FAILURE_EXCERPT_LINES:]) or 'XX(no output)XX', |
| `x_counterfactual__mutmut_98` | 1461 | 'failure': '\n'.join(output[-FAILURE_EXCERPT_LINES:]) or '(no output)', | 'failure': '\n'.join(output[-FAILURE_EXCERPT_LINES:]) or '(NO OUTPUT)', |
| `x_build_parser__mutmut_13` | 1469 | select = commands.add_parser('select', help='record changed sources and lines (CI)') | select = commands.add_parser('select', help=None) |
| `x_build_parser__mutmut_15` | 1469 | select = commands.add_parser('select', help='record changed sources and lines (CI)') | select = commands.add_parser('select', ) |
| `x_build_parser__mutmut_18` | 1469 | select = commands.add_parser('select', help='record changed sources and lines (CI)') | select = commands.add_parser('select', help='XXrecord changed sources and lines (CI)XX') |
| `x_build_parser__mutmut_19` | 1469 | select = commands.add_parser('select', help='record changed sources and lines (CI)') | select = commands.add_parser('select', help='record changed sources and lines (ci)') |
| `x_build_parser__mutmut_20` | 1469 | select = commands.add_parser('select', help='record changed sources and lines (CI)') | select = commands.add_parser('select', help='RECORD CHANGED SOURCES AND LINES (CI)') |
| `x_build_parser__mutmut_23` | 1470 | analysis = commands.add_parser('run', help='run bounded PIT and judge the result (CI)') | analysis = commands.add_parser('run', help=None) |
| `x_build_parser__mutmut_25` | 1470 | analysis = commands.add_parser('run', help='run bounded PIT and judge the result (CI)') | analysis = commands.add_parser('run', ) |
| `x_build_parser__mutmut_28` | 1470 | analysis = commands.add_parser('run', help='run bounded PIT and judge the result (CI)') | analysis = commands.add_parser('run', help='XXrun bounded PIT and judge the result (CI)XX') |
| `x_build_parser__mutmut_29` | 1470 | analysis = commands.add_parser('run', help='run bounded PIT and judge the result (CI)') | analysis = commands.add_parser('run', help='run bounded pit and judge the result (ci)') |
| `x_build_parser__mutmut_30` | 1470 | analysis = commands.add_parser('run', help='run bounded PIT and judge the result (CI)') | analysis = commands.add_parser('run', help='RUN BOUNDED PIT AND JUDGE THE RESULT (CI)') |
| `x_build_parser__mutmut_65` | 1478 | 'dispositions', help='local: check entries or propose identities after a refactor') | 'dispositions', help=None) |
| `x_build_parser__mutmut_67` | 1478 | 'dispositions', help='local: check entries or propose identities after a refactor') | 'dispositions', ) |
| `x_build_parser__mutmut_70` | 1478 | 'dispositions', help='local: check entries or propose identities after a refactor') | 'dispositions', help='XXlocal: check entries or propose identities after a refactorXX') |
| `x_build_parser__mutmut_71` | 1478 | 'dispositions', help='local: check entries or propose identities after a refactor') | 'dispositions', help='LOCAL: CHECK ENTRIES OR PROPOSE IDENTITIES AFTER A REFACTOR') |
| `x_build_parser__mutmut_75` | 1480 | help='a PIT mutations.xml; repeatable') | help=None) |
| `x_build_parser__mutmut_79` | 1480 | help='a PIT mutations.xml; repeatable') | ) |
| `x_build_parser__mutmut_85` | 1480 | help='a PIT mutations.xml; repeatable') | help='XXa PIT mutations.xml; repeatableXX') |
| `x_build_parser__mutmut_86` | 1480 | help='a PIT mutations.xml; repeatable') | help='a pit mutations.xml; repeatable') |
| `x_build_parser__mutmut_87` | 1480 | help='a PIT mutations.xml; repeatable') | help='A PIT MUTATIONS.XML; REPEATABLE') |
| `x_build_parser__mutmut_105` | 1483 | dispositions.add_argument('--base', help='commit the change is judged against (--check)') | dispositions.add_argument('--base', help=None) |
| `x_build_parser__mutmut_107` | 1483 | dispositions.add_argument('--base', help='commit the change is judged against (--check)') | dispositions.add_argument('--base', ) |
| `x_build_parser__mutmut_110` | 1483 | dispositions.add_argument('--base', help='commit the change is judged against (--check)') | dispositions.add_argument('--base', help='XXcommit the change is judged against (--check)XX') |
| `x_build_parser__mutmut_111` | 1483 | dispositions.add_argument('--base', help='commit the change is judged against (--check)') | dispositions.add_argument('--base', help='COMMIT THE CHANGE IS JUDGED AGAINST (--CHECK)') |
| `x_build_parser__mutmut_114` | 1485 | help='the reports come from a run with a per-class mutant limit') | help=None) |
| `x_build_parser__mutmut_117` | 1485 | help='the reports come from a run with a per-class mutant limit') | ) |
| `x_build_parser__mutmut_122` | 1485 | help='the reports come from a run with a per-class mutant limit') | help='XXthe reports come from a run with a per-class mutant limitXX') |
| `x_build_parser__mutmut_123` | 1485 | help='the reports come from a run with a per-class mutant limit') | help='THE REPORTS COME FROM A RUN WITH A PER-CLASS MUTANT LIMIT') |
| `x_build_parser__mutmut_126` | 1487 | 'counterfactual', help='local: produce killed-out-of-lane evidence for one mutant') | 'counterfactual', help=None) |
| `x_build_parser__mutmut_128` | 1487 | 'counterfactual', help='local: produce killed-out-of-lane evidence for one mutant') | 'counterfactual', ) |
| `x_build_parser__mutmut_131` | 1487 | 'counterfactual', help='local: produce killed-out-of-lane evidence for one mutant') | 'counterfactual', help='XXlocal: produce killed-out-of-lane evidence for one mutantXX') |
| `x_build_parser__mutmut_132` | 1487 | 'counterfactual', help='local: produce killed-out-of-lane evidence for one mutant') | 'counterfactual', help='LOCAL: PRODUCE KILLED-OUT-OF-LANE EVIDENCE FOR ONE MUTANT') |
| `x_build_parser__mutmut_135` | 1489 | help='unified diff injecting exactly the mutant') | help=None) |
| `x_build_parser__mutmut_138` | 1489 | help='unified diff injecting exactly the mutant') | ) |
| `x_build_parser__mutmut_142` | 1489 | help='unified diff injecting exactly the mutant') | help='XXunified diff injecting exactly the mutantXX') |
| `x_build_parser__mutmut_143` | 1489 | help='unified diff injecting exactly the mutant') | help='UNIFIED DIFF INJECTING EXACTLY THE MUTANT') |
| `x_build_parser__mutmut_146` | 1491 | help='after '--': the command that runs the test in its own process') | help=None) |
| `x_build_parser__mutmut_149` | 1491 | help='after '--': the command that runs the test in its own process') | ) |
| `x_build_parser__mutmut_152` | 1491 | help='after '--': the command that runs the test in its own process') | help='XXafter '--': the command that runs the test in its own processXX') |
| `x_build_parser__mutmut_153` | 1491 | help='after '--': the command that runs the test in its own process') | help='AFTER '--': THE COMMAND THAT RUNS THE TEST IN ITS OWN PROCESS') |
| `x_main__mutmut_11` | 1503 | parser.error('dispositions requires --check, --remap or both') | parser.error('XXdispositions requires --check, --remap or bothXX') |
| `x_main__mutmut_16` | 1505 | parser.error('dispositions --check requires --base') | parser.error('XXdispositions --check requires --baseXX') |

## equivalent (explicit default): 14

`subprocess` defaults to `shell=False`, and `None` is falsy, so the command runs identically. The keyword stays explicit because docs/VERIFICATION.md documents that every subprocess uses an argument list with `shell=False`, a security property reviewers check by reading the call.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_merge_base_file__mutmut_3` | 1192 | 'HEAD'], shell=False).decode().strip() | 'HEAD'], shell=None).decode().strip() |
| `x_merge_base_file__mutmut_5` | 1192 | 'HEAD'], shell=False).decode().strip() | 'HEAD'], ).decode().strip() |
| `x_merge_base_file__mutmut_19` | 1195 | shell=False) | shell=None) |
| `x_merge_base_file__mutmut_21` | 1195 | shell=False) | ) |
| `x_merge_base_file__mutmut_39` | 1199 | shell=False).decode('utf-8') | shell=None).decode('utf-8') |
| `x_merge_base_file__mutmut_41` | 1199 | shell=False).decode('utf-8') | ).decode('utf-8') |
| `x_current_commit__mutmut_2` | 1318 | shell=False).decode().strip() | shell=None).decode().strip() |
| `x_current_commit__mutmut_4` | 1318 | shell=False).decode().strip() | ).decode().strip() |
| `x_run_test_command__mutmut_10` | 1421 | shell=False) | ) |
| `x_run_test_command__mutmut_5` | 1421 | shell=False) | shell=None) |
| `x_counterfactual__mutmut_32` | 1444 | if subprocess.run(git + [str(patch_file)], shell=False).returncode: | if subprocess.run(git + [str(patch_file)], shell=None).returncode: |
| `x_counterfactual__mutmut_34` | 1444 | if subprocess.run(git + [str(patch_file)], shell=False).returncode: | if subprocess.run(git + [str(patch_file)], ).returncode: |
| `x_counterfactual__mutmut_48` | 1450 | shell=False).returncode == 0 | shell=None).returncode == 0 |
| `x_counterfactual__mutmut_50` | 1450 | shell=False).returncode == 0 | ).returncode == 0 |

## equivalent (unspecified layout): 3

CONV-202 specifies the content of `results.json`, not its indentation; every JSON reader parses the same document.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_write_results__mutmut_18` | 1185 | (output / 'results.json').write_text(json.dumps(document, indent=2) + '\n') | (output / 'results.json').write_text(json.dumps(document, indent=None) + '\n') |
| `x_write_results__mutmut_20` | 1185 | (output / 'results.json').write_text(json.dumps(document, indent=2) + '\n') | (output / 'results.json').write_text(json.dumps(document, ) + '\n') |
| `x_write_results__mutmut_21` | 1185 | (output / 'results.json').write_text(json.dumps(document, indent=2) + '\n') | (output / 'results.json').write_text(json.dumps(document, indent=3) + '\n') |

## equivalent (sentinel): 2

An unparsable PIT index must never equal a validated entry index, which is a non-negative integer (CONV-201); `-1`, `-2` and `None` all satisfy that. `+1` is killed by a test.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_mutant_identity__mutmut_7` | 793 | indexes.append(-1)  # never equal to a validated entry index | indexes.append(None)  # never equal to a validated entry index |
| `x_mutant_identity__mutmut_9` | 793 | indexes.append(-1)  # never equal to a validated entry index | indexes.append(-2)  # never equal to a validated entry index |

## equivalent (initial state): 1

Only a previous line starting with `--- ` marks a header; any other initial value, including `XXXX`, gives the same first-line decision.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_patch_paths__mutmut_2` | 551 | paths, previous = [], '' | paths, previous = [], 'XXXX' |

## equivalent (falsy initial value): 1

`touched` is only read as `touched and ...`; `[]` and `None` are both falsy when the patch was rejected before paths were read.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_evidence_problems__mutmut_13` | 573 | touched = [] | touched = None |

## equivalent (grammar): 1

CONV-201 validates `test` against `<class>#<method>` with exactly one `#`, so `partition` and `rpartition` split it identically.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_static_staleness__mutmut_30` | 827 | test_class = entry['test'].partition('#')[0].partition('$')[0] | test_class = entry['test'].rpartition('#')[0].partition('$')[0] |

## equivalent (fixed path): 1

`path` is the constant `.github/mutation-dispositions.toml`, never option-like, so `git ls-tree` lists it with or without the `--` separator (an extra path argument matches nothing).

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_merge_base_file__mutmut_34` | 1194 | '--name-only', commit_id(merge_base), '--', path], | '--name-only', commit_id(merge_base), 'XX--XX', path], |

## equivalent (codec alias): 1

Python codec names are case-insensitive: `UTF-8` and `utf-8` name the same codec.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_merge_base_file__mutmut_51` | 1199 | shell=False).decode('utf-8') | shell=False).decode('UTF-8') |

## equivalent (unused result): 1

The check helper reports file errors from its own list and never reads the verdict's `errors` or `clean` fields, which are the only uses of this argument.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_check_dispositions__mutmut_51` | 1336 | verdict, accepted = judge_dispositions([] if errors else entries, errors, | verdict, accepted = judge_dispositions([] if errors else entries, None, |

## equivalent (unreachable member): 1

The set only matters for characters below U+0020; adding `X` to it changes no control character decision.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_toml_string__mutmut_15` | 1401 | and not any((ord(character) < 32 and character not in '\n\t') or ord(character) == 127 | and not any((ord(character) < 32 and character not in 'XX\n\tXX') or ord(character) == 127 |

## equivalent (falsy default): 1

`json.dumps` treats `None` like `False`: non-ASCII text stays literal, as TOML allows.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_toml_string__mutmut_28` | 1404 | return json.dumps(value, ensure_ascii=False).replace('\x7f', '\\u007f') | return json.dumps(value, ensure_ascii=None).replace('\x7f', '\\u007f') |

## equivalent (escape case): 1

TOML `\uXXXX` escapes accept upper- and lower-case hexadecimal digits; tomllib reads both to U+007F.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_toml_string__mutmut_34` | 1404 | return json.dumps(value, ensure_ascii=False).replace('\x7f', '\\u007f') | return json.dumps(value, ensure_ascii=False).replace('\x7f', '\\u007F') |

## Changed-line scope round (CONV-205/CONV-206)

Run: mutmut 3.8.1 against `test_pr_mutation*.py`, scoped by mutant-name glob to the 34 functions this change wrote or rewrote (`source_paths = pr_mutation.py`). Last round: 2151 mutants of those functions, 1809 killed. Of the survivors, 81 sit on lines this change wrote and are recorded below; the rest sit on lines it did not touch and remain advisory debt, as in the Java lane. Line numbers are of the revision that follows `c9f670a7777b`.

Four rounds ran: each one's survivors were resolved by a behaviour test derived from the requirement, or by removing code with no observable effect (the `debt_limit` parameter threading, three dead defaults, a capacity hint, and one redundant guard in `is_clean`), and the next round measured the result. In-scope survivors fell 161 -> 154 -> 116 -> 89 -> 81. What the rounds found, rather than the counts, is in the pull request.

**Every survivor in the original measured tables was verified by injection.** mutmut selects the tests for a mutant from its own coverage stats, and on this change it reported three mutants of `reason` as surviving that the suite in fact kills (`error.args[1]`, and two mutations of `str(error) or error.__class__.__name__`); the same three reproduced in every round. So each survivor was injected into a copy of the reporter and judged by running the whole suite, with no coverage selection. A disposition claiming "no test detects this" would have been false for those three.

Review correction: the measured run metadata and historical counts above are unchanged.
Nine claims are withdrawn and now covered by behaviour tests rather than dispositioned:
`x_format_full_scope__mutmut_46`, `47` (actual completion labels),
`x_prepare_analysis__mutmut_49`, `50` (the documented `targets.txt` artifact), `54`, `55`
(exact newline-delimited PIT class selectors), `62`, `63` (the report directory the reporter
reads), and `x_window_base__mutmut_11` (Git's exact UTC cutoff). The oracles are
`LaneCommandTest.test_pit_targets_and_report_location_follow_the_artifact_contract` and
`FullScopeTest.test_complete_scheduled_reports_are_never_labelled_incomplete` /
`test_git_receives_the_exact_utc_cutoff`.

The four `x_read_census__mutmut_53`, `54`, `57`, `58` claims also leave the wording table:
they rename unused dictionary keys, not prose. The redundant stored `class` and `mutator`
fields are now removed; identity already owns both, and consumers read only source and line
from the value. Review of the remaining rows found prose, layout, argparse help and the
three narrowly justified non-wording equivalents below. Thus 68 of the historically measured
81 remain dispositioned here (65 wording, three other equivalents); nine now have contract
tests and four disappeared with unused fields. No new mutation run is claimed.

The source-inspection test that demanded explicit `shell=False` has been removed. The
14 shell-default equivalents in the earlier section remain valid. The following ten additional
variants are likewise equivalent, individually identified by caller, executable boundary and
keyword transformation rather than unavailable mutmut run IDs. Python defaults to
`shell=False`; `None` is also falsy, so none changes behavior. The explicit keyword documents
the invariant in docs/VERIFICATION.md, and no behaviour test can detect its removal. Real
Git repositories and helper commands with literal shell metacharacters now exercise these
boundaries behaviorally; `execute` already has its literal-argument and log contract test.
These ten reviewed variants are additional dispositions, not additions to the measured 81.

| Caller / boundary | Original | Mutated |
|---|---|---|
| `changed_line_map` / Git diff | `shell=False` | keyword omitted |
| `changed_line_map` / Git diff | `shell=False` | `shell=None` |
| `changed_sources` / Git name-only diff | `shell=False` | keyword omitted |
| `changed_sources` / Git name-only diff | `shell=False` | `shell=None` |
| `changed_sources` / Git ls-tree | `shell=False` | keyword omitted |
| `changed_sources` / Git ls-tree | `shell=False` | `shell=None` |
| `execute` / Popen | `shell=False` | keyword omitted |
| `execute` / Popen | `shell=False` | `shell=None` |
| `window_base` / Git rev-list | `shell=False` | keyword omitted |
| `window_base` / Git rev-list | `shell=False` | `shell=None` |

### equivalent (wording): 65

CONV-202 fixes what the lane's text must carry - the entry position, the violated rule, the resolving action, the counts, the kind, the census reasons and the violations - and CONV-206 what the scheduled report must state. Headings, argparse help texts, blank lines and the exact wording around those elements are not specified. Each mutant below changes only wording, letter case or an added `XX` decoration while keeping every specified element, so no specified behaviour differs. Tests for the wording itself are what CONV-202 forbids.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_attach_census__mutmut_30` | 1455 | + '; '.join(census['unreadable'])) | + 'XX; XX'.join(census['unreadable'])) |
| `x_build_parser__mutmut_2` | 1911 | parser = argparse.ArgumentParser(description=__doc__) | parser = argparse.ArgumentParser(description=None) |
| `x_build_parser__mutmut_150` | 1935 | help='the reports come from a rerun with a per-class mutant limit') | help=None) |
| `x_build_parser__mutmut_153` | 1935 | help='the reports come from a rerun with a per-class mutant limit') | ) |
| `x_build_parser__mutmut_158` | 1935 | help='the reports come from a rerun with a per-class mutant limit') | help='XXthe reports come from a rerun with a per-class mutant limitXX') |
| `x_build_parser__mutmut_159` | 1935 | help='the reports come from a rerun with a per-class mutant limit') | help='THE REPORTS COME FROM A RERUN WITH A PER-CLASS MUTANT LIMIT') |
| `x_counterfactual__mutmut_39` | 1889 | raise CounterfactualError('the patch does not apply to the working tree') | raise CounterfactualError('XXthe patch does not apply to the working treeXX') |
| `x_counterfactual__mutmut_67` | 1897 | + ', '.join(paths) + ' from version control before ' | + 'XX, XX'.join(paths) + ' from version control before ' |
| `x_counterfactual__mutmut_70` | 1898 | 'continuing') | 'XXcontinuingXX') |
| `x_counterfactual__mutmut_71` | 1898 | 'continuing') | 'CONTINUING') |
| `x_counterfactual__mutmut_75` | 1900 | raise CounterfactualError('the test passes with the mutant injected; it does not detect ' | raise CounterfactualError('XXthe test passes with the mutant injected; it does not detect XX' |
| `x_format_census__mutmut_36` | in `format_census` | lines.append('') | lines.append('XXXX') |
| `x_format_census__mutmut_12` | 1147 | f"measures them (CONV-206). Identities: `{Path(census['file']).name}`.", ''] | f"measures them (CONV-206). Identities: `{Path(census['file']).name}`.", 'XXXX'] |
| `x_format_census__mutmut_18` | 1150 | f'restriction wrote them, so this is a defect in it:', '']) | f'restriction wrote them, so this is a defect in it:', 'XXXX']) |
| `x_format_census__mutmut_40` | 1157 | lines.extend(['The restriction removed mutants on changed lines, which fails this run ' | lines.extend(['XXThe restriction removed mutants on changed lines, which fails this run XX' |
| `x_format_census__mutmut_41` | 1157 | lines.extend(['The restriction removed mutants on changed lines, which fails this run ' | lines.extend(['the restriction removed mutants on changed lines, which fails this run ' |
| `x_format_dispositions__mutmut_118` | in `format_dispositions` | lines.append('') | lines.append('XXXX') |
| `x_format_dispositions__mutmut_130` | in `format_dispositions` | lines.append('') | lines.append('XXXX') |
| `x_format_dispositions__mutmut_122` | 1225 | lines.extend([f"`{ASSOCIATIONS_FILE}` is invalid; no association applies:", '']) | lines.extend([f"`{ASSOCIATIONS_FILE}` is invalid; no association applies:", 'XXXX']) |
| `x_format_full_scope__mutmut_122` | in `format_full_scope` | lines.append('') | lines.append('XXXX') |
| `x_format_full_scope__mutmut_2` | 1233 | lines = ['# Full-scope mutation report (scheduled)', '', | lines = ['XX# Full-scope mutation report (scheduled)XX', '', |
| `x_format_full_scope__mutmut_5` | 1233 | lines = ['# Full-scope mutation report (scheduled)', '', | lines = ['# Full-scope mutation report (scheduled)', 'XXXX', |
| `x_format_full_scope__mutmut_19` | 1238 | 'the pull-request lane judges the changed lines (CONV-202).', '', | 'XXthe pull-request lane judges the changed lines (CONV-202).XX', '', |
| `x_format_full_scope__mutmut_20` | 1238 | 'the pull-request lane judges the changed lines (CONV-202).', '', | 'the pull-request lane judges the changed lines (conv-202).', '', |
| `x_format_full_scope__mutmut_21` | 1238 | 'the pull-request lane judges the changed lines (CONV-202).', '', | 'THE PULL-REQUEST LANE JUDGES THE CHANGED LINES (CONV-202).', '', |
| `x_format_full_scope__mutmut_22` | 1238 | 'the pull-request lane judges the changed lines (CONV-202).', '', | 'the pull-request lane judges the changed lines (CONV-202).', 'XXXX', |
| `x_format_full_scope__mutmut_23` | 1239 | 'A class nothing changed in the window is absent from this report.', ''] | 'XXA class nothing changed in the window is absent from this report.XX', ''] |
| `x_format_full_scope__mutmut_24` | 1239 | 'A class nothing changed in the window is absent from this report.', ''] | 'a class nothing changed in the window is absent from this report.', ''] |
| `x_format_full_scope__mutmut_25` | 1239 | 'A class nothing changed in the window is absent from this report.', ''] | 'A CLASS NOTHING CHANGED IN THE WINDOW IS ABSENT FROM THIS REPORT.', ''] |
| `x_format_full_scope__mutmut_26` | 1239 | 'A class nothing changed in the window is absent from this report.', ''] | 'A class nothing changed in the window is absent from this report.', 'XXXX'] |
| `x_format_full_scope__mutmut_34` | 1241 | lines.extend([f"## {escape(result['module'])}: {escape(result['state'])}", '']) | lines.extend([f"## {escape(result['module'])}: {escape(result['state'])}", 'XXXX']) |
| `x_format_full_scope__mutmut_42` | 1243 | lines.extend([escape(result['error']), '']) | lines.extend([escape(result['error']), 'XXXX']) |
| `x_format_full_scope__mutmut_49` | 1245 | lines.extend(['Incomplete: this is not a complete debt report for the module.', '']) | lines.extend(['XXIncomplete: this is not a complete debt report for the module.XX', '']) |
| `x_format_full_scope__mutmut_50` | 1245 | lines.extend(['Incomplete: this is not a complete debt report for the module.', '']) | lines.extend(['incomplete: this is not a complete debt report for the module.', '']) |
| `x_format_full_scope__mutmut_52` | 1245 | lines.extend(['Incomplete: this is not a complete debt report for the module.', '']) | lines.extend(['Incomplete: this is not a complete debt report for the module.', 'XXXX']) |
| `x_format_full_scope__mutmut_64` | 1250 | lines.extend([f"`{associations['file']}` is invalid; the lane would reject it:", ''] | lines.extend([f"`{associations['file']}` is invalid; the lane would reject it:", 'XXXX'] |
| `x_format_full_scope__mutmut_66` | 1251 | + ['- ' + escape(error) for error in associations['errors']] + ['']) | + ['XX- XX' + escape(error) for error in associations['errors']] + ['']) |
| `x_format_full_scope__mutmut_70` | 1251 | + ['- ' + escape(error) for error in associations['errors']] + ['']) | + ['- ' + escape(error) for error in associations['errors']] + ['XXXX']) |
| `x_format_full_scope__mutmut_78` | 1253 | lines.extend([f"`{stale['file']}` is invalid; no entry was judged:", ''] | lines.extend([f"`{stale['file']}` is invalid; no entry was judged:", 'XXXX'] |
| `x_format_full_scope__mutmut_80` | 1254 | + ['- ' + escape(error) for error in stale['errors']] + ['']) | + ['XX- XX' + escape(error) for error in stale['errors']] + ['']) |
| `x_format_full_scope__mutmut_84` | 1254 | + ['- ' + escape(error) for error in stale['errors']] + ['']) | + ['- ' + escape(error) for error in stale['errors']] + ['XXXX']) |
| `x_format_full_scope__mutmut_88` | 1256 | lines.extend([f"## Dispositions entries this report proves stale (advisory)", '', | lines.extend([f"## Dispositions entries this report proves stale (advisory)", 'XXXX', |
| `x_format_full_scope__mutmut_89` | 1257 | 'Their classes were mutated with nothing sampled and nothing restricted, ' | 'XXTheir classes were mutated with nothing sampled and nothing restricted, XX' |
| `x_format_full_scope__mutmut_90` | 1257 | 'Their classes were mutated with nothing sampled and nothing restricted, ' | 'their classes were mutated with nothing sampled and nothing restricted, ' |
| `x_format_full_scope__mutmut_91` | 1257 | 'Their classes were mutated with nothing sampled and nothing restricted, ' | 'THEIR CLASSES WERE MUTATED WITH NOTHING SAMPLED AND NOTHING RESTRICTED, ' |
| `x_format_full_scope__mutmut_122` | 1264 | lines.append('') | lines.append('XXXX') |
| `x_format_summary__mutmut_46` | 1281 | lines.extend([f"## {escape(result['module'])}: {escape(result['state'])}", '']) | lines.extend([f"## {escape(result['module'])}: {escape(result['state'])}", 'XXXX']) |
| `x_format_summary__mutmut_54` | 1283 | lines.extend([escape(result['error']), '']) | lines.extend([escape(result['error']), 'XXXX']) |
| `x_format_summary__mutmut_61` | 1285 | lines.extend(['No mutation analysis ran; no mutant has a status.', '']) | lines.extend(['XXNo mutation analysis ran; no mutant has a status.XX', '']) |
| `x_format_summary__mutmut_64` | 1285 | lines.extend(['No mutation analysis ran; no mutant has a status.', '']) | lines.extend(['No mutation analysis ran; no mutant has a status.', 'XXXX']) |
| `x_format_summary__mutmut_72` | 1289 | 'Mutant scope: the changed lines, complete and unsampled.', '']) | 'Mutant scope: the changed lines, complete and unsampled.', 'XXXX']) |
| `x_format_summary__mutmut_97` | 1297 | 'are the ones its result stream recorded before the deadline killed it ' | 'XXare the ones its result stream recorded before the deadline killed it XX' |
| `x_format_summary__mutmut_98` | 1297 | 'are the ones its result stream recorded before the deadline killed it ' | 'ARE THE ONES ITS RESULT STREAM RECORDED BEFORE THE DEADLINE KILLED IT ' |
| `x_judge_entry_scope__mutmut_49` | 965 | + ('' if mutant or censused | + ('XXXX' if mutant or censused |
| `x_judge_entry_scope__mutmut_52` | 966 | else '; no reported mutant matches it any more, so ' + REMAP_HINT)) | else 'XX; no reported mutant matches it any more, so XX' + REMAP_HINT)) |
| `x_judge_entry_scope__mutmut_53` | 966 | else '; no reported mutant matches it any more, so ' + REMAP_HINT)) | else '; NO REPORTED MUTANT MATCHES IT ANY MORE, SO ' + REMAP_HINT)) |
| `x_prepare_analysis__mutmut_21` | 1347 | raise ValueError('Empty target selection; refusing whole-module mutation') | raise ValueError('XXEmpty target selection; refusing whole-module mutationXX') |
| `x_prepare_analysis__mutmut_44` | 1354 | raise Unmapped('No test maps to any changed source; PIT has no baseline to collect') | raise Unmapped('XXNo test maps to any changed source; PIT has no baseline to collectXX') |
| `x_prepare_analysis__mutmut_45` | 1354 | raise Unmapped('No test maps to any changed source; PIT has no baseline to collect') | raise Unmapped('no test maps to any changed source; pit has no baseline to collect') |
| `x_prepare_analysis__mutmut_68` | 1367 | raise ValueError('No changed-line map for this module; refusing to restrict the scope') | raise ValueError('XXNo changed-line map for this module; refusing to restrict the scopeXX') |
| `x_prepare_analysis__mutmut_69` | 1367 | raise ValueError('No changed-line map for this module; refusing to restrict the scope') | raise ValueError('no changed-line map for this module; refusing to restrict the scope') |
| `x_read_selection__mutmut_31` | 1620 | raise ValueError('selection.json carries a malformed dispositions_base') | raise ValueError('XXselection.json carries a malformed dispositions_baseXX') |
| `x_read_selection__mutmut_46` | 1629 | raise ValueError('Selection manifest has no changed lines for: ' + ', '.join(missing)) | raise ValueError('XXSelection manifest has no changed lines for: XX' + ', '.join(missing)) |
| `x_read_selection__mutmut_50` | 1629 | raise ValueError('Selection manifest has no changed lines for: ' + ', '.join(missing)) | raise ValueError('Selection manifest has no changed lines for: ' + 'XX, XX'.join(missing)) |
| `x_window_base__mutmut_4` | 1672 | raise ValueError('--window-days must be positive') | raise ValueError('XX--window-days must be positiveXX') |

### equivalent (short circuit): 1

The guarded lookup only decides what `censused` holds, and every path that reads it is reached only when no reported mutant matched. With a mutant matched, `judge_matched_mutant` returns first and the value is never read, so evaluating it changes nothing observable.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_judge_entry_scope__mutmut_2` | 957 | censused = None if mutant else context['census'].get(identity_of(entry)) | censused = None if (mutant) and False else context['census'].get(identity_of(entry)) |

### equivalent (falsy initial value): 1

The name is initialised only to be falsy until a recovered report replaces it, and every reader tests its truth. An empty string is as falsy as `None`, so no behaviour differs.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_attach_report__mutmut_7` | 1476 | recovered = None | recovered = "" |

### equivalent (unused argument): 1

The call builds a report from an empty mutant list, and the changed-line index is consulted only to attribute a mutant. With no mutants to attribute, the argument is never read.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_resolve_empty_scope__mutmut_15` | 1467 | **build_report([], index, allow_empty=True)) | **build_report([], None, allow_empty=True)) |

## Comment-only source round (CONV-205)

Run: mutmut 3.8.1 with `test_pr_mutation_comment_only.py`, `test_pr_mutation.py` and
`test_pr_mutation_edges.py`, limited by mutant name to the functions this change wrote or edited:
897 mutants, 709 killed, 147 survived and 41 ended by signal 9 without a verdict. 40 of the last
two groups were checked further: those whose original line was in this change's diff, by text. Each
was injected into a copy of the script and run against those three files and
`test_pr_mutation_dispositions.py`; the unmutated copy passes all four. 15 were killed.
This round added behaviour tests for requirements the first tests had missed: an escaped
backslash removed from a string, a malformed escape followed by a backslash pair, a former symbolic
link listed before a comment-only source, each split job's own list, the list of a run killed
between modules, and a list exactly at the summary's limit. Of the other 25, 3 fell out with
`full_scope`, 18 are listed here; 4 are `shell=` variants on unchanged lines that match by text
and are covered by the sections above.
The other 148 undecided or surviving mutants sit on lines this change did not write and were not
examined. Review afterwards restored `full_scope` to its state on `main`, so the 3 mutants of its
`results.json` line left the examined set with it.

mutmut does not mutate the two lexer patterns. 54 hand-made variants of them were each killed by
`test_pr_mutation_comment_only.py`.

Second round, over the lines review itself changed: `changed_sources`'s
`exclude_comment_only` parameter and the branch it guards, the `select` command's call, and
`judge_entry_scope`'s class evidence, its `complete` decision and the two conditions that read
it. Those are a keyword default, two boolean expressions and the operands of one conditional, so
the 24 mutants they admit were written by hand - each operand dropped, each comparison negated,
each boolean operator swapped, each lookup key and judgement name exchanged, and the conditional's
branches swapped - injected one at a time into a copy of the script and run against all four
`test_pr_mutation*.py` files; the unmutated copy passes. 22 were killed, 2 are equivalent and
listed below.

Two mutants first survived and are now killed by behaviour tests the round added. Dropping
`or censused` would tell an author to remap a mutant the restriction had only moved off the diff
(`test_a_censused_mutant_of_a_changed_method_is_not_reported_as_gone`). Reading the census guard
as `evidence is None` would answer a censused entry of an unfinished module with the
restriction's advice instead of the run's own rejected-evidence reasons
(`test_an_unfinished_run_names_its_own_reason_instead_of_the_restrictions`). A third,
`('' if ...)` to `('XX' if ...)`, is killed by asserting that a suppressed clause leaves the
action ending at `checked_at`.

### equivalent (falsy default): 1

`exclude_comment_only` is only ever tested for truth, and the two callers that take its default - `full_scope` and `check_dispositions` - behave the same for `False` and `None`.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `changed_sources default` | 270 | def changed_sources(root, base, head, exclude_comment_only=False): | def changed_sources(root, base, head, exclude_comment_only=None): |

### equivalent (one completion decision): 1

CONV-202 requires every completion-based judgement to share one named evidence decision, which `CompletionEvidence.permits` implements by answering from the rejection set alone; it only rejects a name outside `COMPLETION_JUDGEMENTS`. Naming another member of that set therefore cannot change the answer, and `CompletionEvidenceTest` crosses every fact with all six.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `judge_entry_scope completeness` | 1148 | complete = evidence is not None and evidence.permits('staleness') | complete = evidence is not None and evidence.permits('acceptance') |

### equivalent (wording): 7

CONV-205 fixes that the summary lists each comment-only source per module with its number of changed lines and how many it left out. The explaining sentence, its letter case and the blank lines around the list are not specified; the mutants change only those.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_format_comment_only__mutmut_13` | 1483 | 'they were not mutated and selected no test (CONV-205).', ''] | 'XXthey were not mutated and selected no test (CONV-205).XX', ''] |
| `x_format_comment_only__mutmut_14` | 1483 | 'they were not mutated and selected no test (CONV-205).', ''] | 'they were not mutated and selected no test (conv-205).', ''] |
| `x_format_comment_only__mutmut_15` | 1483 | 'they were not mutated and selected no test (CONV-205).', ''] | 'THEY WERE NOT MUTATED AND SELECTED NO TEST (CONV-205).', ''] |
| `x_format_comment_only__mutmut_16` | 1483 | 'they were not mutated and selected no test (CONV-205).', ''] | 'they were not mutated and selected no test (CONV-205).', 'XXXX'] |
| `x_format_comment_only__mutmut_22` | 1487 | return lines + [''] | return lines + ['XXXX'] |
| `x_format_summary__mutmut_62` | 1547 | return '\n'.join(lines + ['No changed main Java/Kotlin code; PIT skipped.', '']) | return '\n'.join(lines + ['XXNo changed main Java/Kotlin code; PIT skipped.XX', '']) |
| `x_format_summary__mutmut_65` | 1547 | return '\n'.join(lines + ['No changed main Java/Kotlin code; PIT skipped.', '']) | return '\n'.join(lines + ['No changed main Java/Kotlin code; PIT skipped.', 'XXXX']) |

### equivalent (explicit default): 6

`subprocess` defaults to `shell=False` and `None` is falsy, as recorded for the other Git calls above.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_comment_only_sources__mutmut_13` | 257 | shell=False) | shell=None) |
| `x_comment_only_sources__mutmut_15` | 257 | shell=False) | ) |
| `x_comment_only_sources__mutmut_49` | 264 | details.split()[2]], shell=False) | details.split()[2]], shell=None) |
| `x_comment_only_sources__mutmut_51` | 264 | details.split()[2]], shell=False) | details.split()[2]], ) |
| `x_merge_base_commit__mutmut_3` | 1929 | 'HEAD'], shell=False).decode().strip()) | 'HEAD'], shell=None).decode().strip()) |
| `x_merge_base_commit__mutmut_5` | 1929 | 'HEAD'], shell=False).decode().strip()) | 'HEAD'], ).decode().strip()) |

### equivalent (fixed path): 2

Every path passed here starts with `bundles/` or is the constant `.github/mutation-dispositions.toml`, so none is option-like, and the extra literal path `XX--XX` names nothing in the tree.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_comment_only_sources__mutmut_33` | 256 | '-r', '-z', merge_base_commit(root, base), '--', *candidates], | '-r', '-z', merge_base_commit(root, base), 'XX--XX', *candidates], |
| `x_merge_base_file__mutmut_22` | 1936 | '--name-only', merge_base, '--', path], | '--name-only', merge_base, 'XX--XX', path], |

### equivalent (unused default): 2

The only production caller, `write_results`, always passes the output directory's name, so the default never reaches a summary. The line changed only because it gained a parameter.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_format_summary__mutmut_1` | 1529 | artifact='pr-mutation', comment_only=None): | artifact='XXpr-mutationXX', comment_only=None): |
| `x_format_summary__mutmut_2` | 1529 | artifact='pr-mutation', comment_only=None): | artifact='PR-MUTATION', comment_only=None): |

### equivalent (unreachable input): 1

`partition` and `rpartition` differ only for a path that holds a tab. `changed_line_map` runs first and refuses such a path, because Git quotes it in the diff.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_comment_only_sources__mutmut_40` | 260 | details, _, path = os.fsdecode(record).partition('\t') | details, _, path = os.fsdecode(record).rpartition('\t') |

## Requirement-derived tests round (CONV-406)

Run: mutmut 3.8.1 against `test_pr_mutation*.py` (`source_paths = pr_mutation.py`) on
`pr_mutation.py` blob `e7edd1f3b5a1da934f75826c587257b023f498ab` with
`test_pr_mutation_requirements.py` blob `c4cb9b6f79818c9a7891dabf86f96d8416e59847`, scoped by
mutant name to what this change wrote: the 26 mutants of `add_requirement_tests` and the five
mutants of `run` on the call it gained (`x_run__mutmut_22` to `26`). Measured: 31 mutants, 29
killed, 2 survived, 0 without a covering test. Both survivors are on a line this change wrote and
are recorded below. The sections above still describe commit
`90e275f5c5c714cef13bb308c60457509fc630b2`; nothing in them was measured again here, and `run`'s
remaining mutants were not measured either, because only its new line is in this round's scope.
Line numbers are of the revision this round measured.

Changed after that measurement, not measured again: merging main brought in the comment-only-source
change of CONV-205, so `pr_mutation.py` is now blob
`06ad6bc8a765d5f47c26e5da534662f4e81b8072`. `add_requirement_tests` is byte-identical and only moved
— it begins at line 1038 and the two survivors below are now on line 1052 — so this round's
measurement of it stands. `run` did change: it gained the `comment_only` argument of
`write_results`, so `x_run__mutmut_22` to `26` no longer name the five mutants of the call this
change added, and the five are unmeasured on the new blob.

Reproduce as the first section describes, plus one condition this round found by getting it wrong:
a test file must load the script under the module name `pr_mutation`, as `test_pr_mutation.py` and
`test_pr_mutation_dispositions.py` do. mutmut's trampoline forwards a call to the mutant only when
the active mutant's module matches the loaded module's `__module__`, so a file that loads the same
script under another name runs the original function throughout. The first run of this round
measured 3 killed and 23 surviving for `add_requirement_tests` because
`test_pr_mutation_requirements.py` loaded it as `scripts.pr_mutation`; the three kills came from the
sibling files that already load it under that name. The name is now `pr_mutation`, and the
totals above are from the run that followed.

### equivalent (wording): 2

CONV-406 fixes that a `requirement-tests.json` in another shape fails the run; the wording of the
refusal is not specified. Both mutants change only the closing half of the message, keeping the file
name the caller matches on, so no specified behaviour differs. A test for the wording itself is what
CONV-202 forbids.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_add_requirement_tests__mutmut_19` | 952 | 'lists of exact top-level test classes') | 'XXlists of exact top-level test classesXX') |
| `x_add_requirement_tests__mutmut_20` | 952 | 'lists of exact top-level test classes') | 'LISTS OF EXACT TOP-LEVEL TEST CLASSES') |

## Process-ending call round (CONV-202)

Run: mutmut 3.8.1 against `test_pr_mutation*.py` (`source_paths = pr_mutation.py`) on
`pr_mutation.py` blob `f2119308debad99490e893137f14c58e51ad30aa` with `test_pr_mutation_dispositions.py` blob
`1115ddf61056cf8cdafdaa7b0b55cdad7341c054`, scoped by mutant name to the four functions this change wrote or edited:
`dispositionable`, `judge_entry_scope`, `judge_matched_mutant` and `apply_dispositions`. Measured:
310 mutants, 287 killed, 23 survived, 0 without a covering test. 6 survivors sit on lines this
change wrote and are recorded below; the other 17 sit on lines it did not change and remain
advisory debt, as in the Java lane. `dispositionable`, which holds the comparison of the mutator
and the description, has no survivor.

The first round measured 336 mutants, 303 killed and 33 survived, 13 of them on written lines, all
in a branch that gave an uncovered process-ending mutant a failure reason of its own: three changed
the kind passed to that branch, two replaced or bypassed the reason it chose, and eight changed its
wording. No requirement specifies a separate reason, so the branch was removed and the general
reason gained one clause instead.

### equivalent (wording): 6

CONV-202 fixes that a failing mutant is listed with a reason, not the reason's words. The clause
added to the reason of an uncovered mutant is prose for the author; the tests read
`never dispositioned` from the unchanged start of that reason.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_apply_dispositions__mutmut_108` | 1313 | 'the existing tests that cover it (CONV-202, CONV-204); only a removed ' | 'XXthe existing tests that cover it (CONV-202, CONV-204); only a removed XX' |
| `x_apply_dispositions__mutmut_109` | 1313 | 'the existing tests that cover it (CONV-202, CONV-204); only a removed ' | 'the existing tests that cover it (conv-202, conv-204); only a removed ' |
| `x_apply_dispositions__mutmut_110` | 1313 | 'the existing tests that cover it (CONV-202, CONV-204); only a removed ' | 'THE EXISTING TESTS THAT COVER IT (CONV-202, CONV-204); ONLY A REMOVED ' |
| `x_apply_dispositions__mutmut_111` | 1314 | 'call that ends the JVM may have a killed-out-of-lane entry instead') | 'XXcall that ends the JVM may have a killed-out-of-lane entry insteadXX') |
| `x_apply_dispositions__mutmut_112` | 1314 | 'call that ends the JVM may have a killed-out-of-lane entry instead') | 'call that ends the jvm may have a killed-out-of-lane entry instead') |
| `x_apply_dispositions__mutmut_113` | 1314 | 'call that ends the JVM may have a killed-out-of-lane entry instead') | 'CALL THAT ENDS THE JVM MAY HAVE A KILLED-OUT-OF-LANE ENTRY INSTEAD') |

## Sources outside the build round (CONV-205)

Run: mutmut 3.8.1 against `test_pr_mutation*.py` (`source_paths = pr_mutation.py`) on
`pr_mutation.py` blob `1c810a7cedca19fa44171b69acac87bc76312fc7` with
`test_pr_mutation_not_built.py` blob `2cb4f1fdc75021d5dd89279751dafbef1f1d7699`, scoped by mutant
name to the twelve functions this change wrote or edited: `main_source`, `built_bundles`,
`select_sources`, `changed_sources`, `format_not_built`, `format_full_scope`, `format_summary`,
`write_results`, `read_selection`, `run`, `full_scope` and `main`. Measured: 1002 mutants, 842 killed,
160 survived, 0 without a covering test. 22 survivors sit on lines this change wrote and are
recorded below; the other 138 sit on lines it did not change and remain advisory debt, as in the
Java lane. Three survivors of `main` match a written line by text only: the `select` command's
`selection.json` line is unchanged, and the same text now also appears in `full_scope`. Line
numbers are of the measured blob.

The first round, before the review below, measured 1005 mutants, 835 killed and 170 survived, 30
of them on written lines. Each of the 11 that the second round no longer showed was resolved
without a test aimed at it. The figures above are the third round's, after `built_bundles` learned to
count a directory as built in every Gradle spelling:

- Removed, no observable effect: the filter `main_source(path)[0] not in built` on the not-built
  list (reading index 1 instead passed), because `select_sources` has already refused every outside source
  of a built bundle; and the type check of `not_built` in `read_selection` (four mutants), whose
  input only the lane's own `select` writes and which no requirement specifies.
- Killed by a requirement-derived input the first tests lacked: the built module now sorts after
  the unbuilt bundles in Git's path order, and the edit includes the bundle's `build.gradle`,
  which Git lists before its sources (`continue` read as `break`, twice); a non-source file at
  `bundles/<name>/src/main` (the moved length guard read with `and`); a comment between `=` and
  `file(...)` in a `projectDir` line, which CONV-205 says is ignored (the comment replaced by
  other text than white space; equivalent since the third round, see below); a listing exactly at the summary's limit (`>` read as `>=`); and a
  run killed between two modules, whose interim `results.json` must already list the paths, as
  for comment-only sources (the interim write without `not_built`).

### equivalent (wording): 9

CONV-205 fixes that the summary and the refusal name what they must: the listed paths, how many
were left out, and `settings.gradle` as the cause. The explaining sentences, their letter case and
the blank line after the list are not specified; the mutants change only those.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_built_bundles__mutmut_21` | 187 | 'source can be judged built or not built') | 'XXsource can be judged built or not builtXX') |
| `x_built_bundles__mutmut_22` | 187 | 'source can be judged built or not built') | 'SOURCE CAN BE JUDGED BUILT OR NOT BUILT') |
| `x_format_not_built__mutmut_3` | 1575 | 'bundle, so nothing compiles them and the lane cannot mutate them (CONV-205).', ''] | 'XXbundle, so nothing compiles them and the lane cannot mutate them (CONV-205).XX', ''] |
| `x_format_not_built__mutmut_4` | 1575 | 'bundle, so nothing compiles them and the lane cannot mutate them (CONV-205).', ''] | 'bundle, so nothing compiles them and the lane cannot mutate them (conv-205).', ''] |
| `x_format_not_built__mutmut_5` | 1575 | 'bundle, so nothing compiles them and the lane cannot mutate them (CONV-205).', ''] | 'BUNDLE, SO NOTHING COMPILES THEM AND THE LANE CANNOT MUTATE THEM (CONV-205).', ''] |
| `x_format_not_built__mutmut_6` | 1575 | 'bundle, so nothing compiles them and the lane cannot mutate them (CONV-205).', ''] | 'bundle, so nothing compiles them and the lane cannot mutate them (CONV-205).', 'XXXX'] |
| `x_format_not_built__mutmut_15` | 1579 | return lines + [''] | return lines + ['XXXX'] |
| `x_format_summary__mutmut_64` | 1640 | return '\n'.join(lines + ['No changed main Java/Kotlin code to mutate; PIT skipped.', '']) | return '\n'.join(lines + ['XXNo changed main Java/Kotlin code to mutate; PIT skipped.XX', '']) |
| `x_format_summary__mutmut_67` | 1640 | return '\n'.join(lines + ['No changed main Java/Kotlin code to mutate; PIT skipped.', '']) | return '\n'.join(lines + ['No changed main Java/Kotlin code to mutate; PIT skipped.', 'XXXX']) |

### equivalent (comment replacement): 1

A project directory's name stands in a Groovy string literal, so its quotes, not the text that
replaces a comment, separate it from its neighbours. The replacement only has to hold no
directory name.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_built_bundles__mutmut_15` | 184 | code = GRADLE_COMMENT.sub(lambda match: ' ' if match[1] else match[0], text) | code = GRADLE_COMMENT.sub(lambda match: 'XX XX' if match[1] else match[0], text) |

### equivalent (codec alias): 1

Python codec names are case-insensitive: `UTF-8` and `utf-8` name the same codec.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_built_bundles__mutmut_5` | 180 | text = (root / SETTINGS_FILE).read_text(encoding='utf-8') | text = (root / SETTINGS_FILE).read_text(encoding='UTF-8') |

### equivalent (locale encoding): 1

Without an explicit encoding Python reads text in the locale's encoding. The C locale is coerced to
UTF-8 (PEP 538) and the lane's runners use a UTF-8 locale, so the same bytes decode, and the same
bytes are refused, as with the explicit argument. The argument stays so that the requirement does
not depend on the locale; the same reasoning is recorded for `fail_before.py`'s reading of this file
in `MUTATION_DISPOSITIONS_EVIDENCE.md`.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_built_bundles__mutmut_2` | 180 | text = (root / SETTINGS_FILE).read_text(encoding='utf-8') | text = (root / SETTINGS_FILE).read_text(encoding=None) |

### equivalent (unused default): 2

The only production caller, `write_results`, always passes the output directory's name, so the
default never reaches a summary. The line changed only because it gained a parameter.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_format_summary__mutmut_1` | 1621 | artifact='pr-mutation', comment_only=None, not_built=()): | artifact='XXpr-mutationXX', comment_only=None, not_built=()): |
| `x_format_summary__mutmut_2` | 1621 | artifact='pr-mutation', comment_only=None, not_built=()): | artifact='PR-MUTATION', comment_only=None, not_built=()): |

### equivalent (unspecified layout): 6

The scheduled report's `selection.json` and `results.json` are JSON documents; their indentation is
not specified and every reader parses them. The lines changed because the documents gained the
`not_built` list.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_full_scope__mutmut_47` | 2234 | (output / 'selection.json').write_text(json.dumps(manifest, indent=2) + '\n') | (output / 'selection.json').write_text(json.dumps(manifest, indent=None) + '\n') |
| `x_full_scope__mutmut_49` | 2234 | (output / 'selection.json').write_text(json.dumps(manifest, indent=2) + '\n') | (output / 'selection.json').write_text(json.dumps(manifest, ) + '\n') |
| `x_full_scope__mutmut_50` | 2234 | (output / 'selection.json').write_text(json.dumps(manifest, indent=2) + '\n') | (output / 'selection.json').write_text(json.dumps(manifest, indent=3) + '\n') |
| `x_full_scope__mutmut_92` | 2245 | 'associations': association_verdict, 'not_built': not_built}, indent=2) + '\n') | 'associations': association_verdict, 'not_built': not_built}, indent=None) + '\n') |
| `x_full_scope__mutmut_94` | 2245 | 'associations': association_verdict, 'not_built': not_built}, indent=2) + '\n') | 'associations': association_verdict, 'not_built': not_built}, ) + '\n') |
| `x_full_scope__mutmut_105` | 2245 | 'associations': association_verdict, 'not_built': not_built}, indent=2) + '\n') | 'associations': association_verdict, 'not_built': not_built}, indent=3) + '\n') |

### equivalent (unread field): 2

The scheduled report writes its `selection.json` and never reads it back, and no other reader
exists; CONV-206 requires the window to be stated in the report, which `results.json` and the
summary do (`FullScopeTest`). The key's text is unchanged; the line was rewritten to hold the
manifest in a variable that can gain the `not_built` list.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_full_scope__mutmut_36` | 2231 | manifest = {'modules': selected, 'changed_lines': changed, 'window': window} | manifest = {'modules': selected, 'changed_lines': changed, 'XXwindowXX': window} |
| `x_full_scope__mutmut_37` | 2231 | manifest = {'modules': selected, 'changed_lines': changed, 'window': window} | manifest = {'modules': selected, 'changed_lines': changed, 'WINDOW': window} |

## Deciding results and refused downloads (CONV-208, CONV-209)

Run: mutmut 3.8.1 on the 448 mutants of the functions this change wrote (`take_second`, `confirm_alone`,
`decides`, `entry_kinds`, `write_entry_kinds`, `read_confirmations`, `whole_records`, `read_stream`,
`format_result`, `format_confirmations`, `download_refused`, `execute_pit`, `refuse_unconfirmed`,
`attach_statuses`) and on the 104 mutants of the lines it changed in `build_report`, `read_report`,
`attach_report`, `analyze_module`, `prepare_analysis`, `apply_dispositions`, `format_summary` and
`load_evidence`. 33 survivors sit on lines this change wrote and are listed here; 11 others sit on lines it did
not change. A first run had shown that no test stopped a part before its confirmations or gave
`download_refused` a log with other bytes; both are cases of CONV-208 and CONV-209 and have a test now. It also
had shown a default status that no record needs, which was removed.

### equivalent (wording): 21

CONV-208 and CONV-209 fix what these texts carry: the mutant, both results, the number of refusals. The
mutants change only the words around them, a blank line or the progress line in the job log.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_apply_dispositions__mutmut_118` | 1501 | reason = ('its first result decides and there is no second one from a test JVM of its ' | reason = ('XXits first result decides and there is no second one from a test JVM of its XX' |
| `x_apply_dispositions__mutmut_119` | 1501 | reason = ('its first result decides and there is no second one from a test JVM of its ' | reason = ('its first result decides and there is no second one from a test jvm of its ' |
| `x_apply_dispositions__mutmut_120` | 1501 | reason = ('its first result decides and there is no second one from a test JVM of its ' | reason = ('ITS FIRST RESULT DECIDES AND THERE IS NO SECOND ONE FROM A TEST JVM OF ITS ' |
| `x_apply_dispositions__mutmut_121` | 1502 | 'own, so it has no result (CONV-208)') | 'XXown, so it has no result (CONV-208)XX') |
| `x_apply_dispositions__mutmut_123` | 1502 | 'own, so it has no result (CONV-208)') | 'OWN, SO IT HAS NO RESULT (CONV-208)') |
| `x_format_confirmations__mutmut_22` | 1573 | f'Only the second result counts:', ''] | f'Only the second result counts:', 'XXXX'] |
| `x_format_confirmations__mutmut_62` | 1543 | lines.append('- Remaining entries: see `results.json`.') | lines.append('- remaining entries: see `results.json`.') |
| `x_format_confirmations__mutmut_65` | 1583 | return lines + [''] | return lines + ['XXXX'] |
| `x_format_summary__mutmut_199` | 1856 | 'before PIT started (CONV-209).', '']) | 'XXbefore PIT started (CONV-209).XX', '']) |
| `x_format_summary__mutmut_200` | 1856 | 'before PIT started (CONV-209).', '']) | 'before pit started (conv-209).', '']) |
| `x_format_summary__mutmut_201` | 1856 | 'before PIT started (CONV-209).', '']) | 'BEFORE PIT STARTED (CONV-209).', '']) |
| `x_format_summary__mutmut_202` | 1856 | 'before PIT started (CONV-209).', '']) | 'before PIT started (CONV-209).', 'XXXX']) |
| `x_refuse_unconfirmed__mutmut_7` | 2307 | missing = [f"{value['mutant']} ({value['alone'] or 'no second result'})" | missing = [f"{value['mutant']} ({value['alone'] or 'XXno second resultXX'})" |
| `x_refuse_unconfirmed__mutmut_31` | 2311 | COMPLETION_FACTS['unconfirmed'] + ': ' + '; '.join(missing)) | COMPLETION_FACTS['unconfirmed'] + 'XX: XX' + '; '.join(missing)) |
| `x_refuse_unconfirmed__mutmut_33` | 2311 | COMPLETION_FACTS['unconfirmed'] + ': ' + '; '.join(missing)) | COMPLETION_FACTS['unconfirmed'] + ': ' + 'XX; XX'.join(missing)) |
| `x_execute_pit__mutmut_50` | 1939 | 'so PIT never started') | 'XXso PIT never startedXX') |
| `x_execute_pit__mutmut_51` | 1939 | 'so PIT never started') | 'so pit never started') |
| `x_execute_pit__mutmut_52` | 1939 | 'so PIT never started') | 'SO PIT NEVER STARTED') |
| `x_execute_pit__mutmut_55` | 1941 | print(f'A repository refused a download; next attempt in {pause} s', flush=True) | print(None, flush=True) |
| `x_execute_pit__mutmut_57` | 1941 | print(f'A repository refused a download; next attempt in {pause} s', flush=True) | print(flush=True) |
| `x_execute_pit__mutmut_56` | 1941 | print(f'A repository refused a download; next attempt in {pause} s', flush=True) | print(f'A repository refused a download; next attempt in {pause} s', flush=None) |

### equivalent (same behaviour): 12

`detected` is compared with `true` only, so any other text means the same. `refused` is read as a truth value.
`UTF-8` and `utf-8` name one codec, and no encoding means it too on every machine that runs the lane. `print`
to the log differs in the time the line appears. The arguments of `TimeoutExpired` are read by nobody: its
handler states the share of the module. No requirement gives a part a last second in which PIT, which needs
several to start, must still be started.

| Mutant | Line | Original | Mutated |
|---|---|---|---|
| `x_take_second__mutmut_31` | 1266 | element.set('detected', 'true' if status == 'KILLED' else 'false') | element.set('detected', 'true' if status == 'KILLED' else 'XXfalseXX') |
| `x_take_second__mutmut_32` | 1266 | element.set('detected', 'true' if status == 'KILLED' else 'false') | element.set('detected', 'true' if status == 'KILLED' else 'FALSE') |
| `x_whole_records__mutmut_8` | 771 | mutations.append(ET.fromstring(record.decode('utf-8'))) | mutations.append(ET.fromstring(record.decode('UTF-8'))) |
| `x_download_refused__mutmut_1` | 1909 | refused = False | refused = None |
| `x_download_refused__mutmut_3` | 1910 | with log.open(encoding='utf-8', errors='replace') as lines: | with log.open(encoding=None, errors='replace') as lines: |
| `x_download_refused__mutmut_5` | 1910 | with log.open(encoding='utf-8', errors='replace') as lines: | with log.open(errors='replace') as lines: |
| `x_download_refused__mutmut_8` | 1910 | with log.open(encoding='utf-8', errors='replace') as lines: | with log.open(encoding='UTF-8', errors='replace') as lines: |
| `x_execute_pit__mutmut_7` | 1927 | if remaining <= 0: | if remaining <= 1: |
| `x_execute_pit__mutmut_8` | 1928 | raise subprocess.TimeoutExpired(command, remaining) | raise subprocess.TimeoutExpired(None, remaining) |
| `x_execute_pit__mutmut_9` | 1928 | raise subprocess.TimeoutExpired(command, remaining) | raise subprocess.TimeoutExpired(command, None) |
| `x_execute_pit__mutmut_58` | 1941 | print(f'A repository refused a download; next attempt in {pause} s', flush=True) | print(f'A repository refused a download; next attempt in {pause} s', ) |
| `x_execute_pit__mutmut_59` | 1941 | print(f'A repository refused a download; next attempt in {pause} s', flush=True) | print(f'A repository refused a download; next attempt in {pause} s', flush=False) |
