# Mutation dispositions of the job rule and the divided mutation analysis (mutmut)

Self-mutation record for [`ci_scope.py`](../ci_scope.py) and for the functions of
[`pr_mutation.py`](../pr_mutation.py) that divide an analysis and judge its parts, kept by the rules of the
Java lane ([CONV-103](../../../spec/CONV-conventions.md#conv-103--specification-before-implementation),
[CONV-201](../../../spec/CONV-conventions.md#conv-201--mutation-disposition-record)): every surviving mutant
is killed by a behaviour test, removed with code that had no observable effect, or listed below with its
reason. No test was written to kill a mutant.

Run: mutmut 3.8.1, two children, hypothesis' health checks off and fewer examples per property, on

| Script | Blob | Tests | Blob | Mutants | Killed | Survived |
|---|---|---|---|---:|---:|---:|
| `ci_scope.py`, whole | `d45022f6cf2eea4b4b966de6bbdd9f145cce7826` | `test_ci_scope.py` | `450240015e70d7cd630ec637a8de29e009ba7d50` | 767 | 673 | 94 |
| `pr_mutation.py`, `divide`, `lane_selection`, `part_identity`, `parse_part`, `list_parts`, `run_part`, `read_part`, `unmeasured_mutants`, `judge`, `attach_evidence` | `6bd1d07fa84b8aba598713b124bdca228a4e7b0f` | `test_pr_mutation_parts.py` | `521d538bb1907bfce6ba80eec88ab5cd740a1844` | 611 | 570 | 41 |

A timeout counts as killed; there was one. The second row ran all `test_pr_mutation*.py` files, and the blob is
the one that this change adds. Mutant names are mutmut's and are valid for these blobs only. Reproduce: copy
the repository, place links to its top-level entries into `.github` (mutmut runs the tests one directory
deeper), write `[mutmut] source_paths = <script>` and the test files as
`pytest_add_cli_args_test_selection` into `.github/scripts/setup.cfg`, and run `mutmut run` there, for
`pr_mutation.py` with the patterns `pr_mutation.x_<function>__*`.

## What the first round asked

- Tests derived from the requirements were missing for: a failure that is advisory (it must be named and
  must not fail the verdict, CONV-502), a file that moves out of a module and several files in one listing
  (CONV-501), a plan that is missing while jobs passed, a job the table does not know, an incomplete
  command line, a mutant on a changed line that the compiler-generated filter removed in its own part, a part
  that selects its targets and tests as the undivided run does, that is stopped, or that belongs to one job
  of the lane, and the lists of what nobody analysed in the joint result (CONV-207).
- Removed, because nothing observable depended on it: a second check for a missing base commit, reading
  sources with replaced characters, the literal of an empty string, and the state `read_part` set before
  the completion evidence decided it.

## Runs before mutmut switches a mutant on: 1

`JOBS` is built when the module is imported, and mutmut activates a mutant only afterwards, so this one never ran. `RepositoryTest.test_the_table_names_every_job_and_every_check` compares the names the function builds with the workflow.

| Mutant | Original | Mutated |
|---|---|---|
| `ci_scope.x_platform_checks__mutmut_1` | return tuple(f'Cross-platform tests ({system} / {lane})' for system in systems for lane in lanes) | return tuple(None) |

## Equivalent (no observable effect): 38

Reason in the table.

| Mutant | Original | Mutated | Reason |
|---|---|---|---|
| `ci_scope.x_named_paths__mutmut_6` | literals = {(double or single).strip('/') for double, single in LITERAL.findall(text)} | literals = {(double or single).strip('XX/XX') for double, single in LITERAL.findall(text)} | Differs only for a name that begins or ends with `X`, which no file or directory a test names has. |
| `ci_scope.x_reads__mutmut_14` | return any('/'.join(parts[:end]) in module.literals for end in range(1, len(parts) + 1)) | return any('/'.join(parts[:end]) in module.literals for end in range(1, len(parts) + 2)) | One step more than the path has segments compares the whole path once again. |
| `ci_scope.x_main__mutmut_9` | commands = parser.add_subparsers(dest='command', required=True) | commands = parser.add_subparsers(required=True) | `dest` only names the attribute; the command is refused without it as well. |
| `ci_scope.x_main__mutmut_11` | commands = parser.add_subparsers(dest='command', required=True) | commands = parser.add_subparsers(dest='XXcommandXX', required=True) | As above. |
| `ci_scope.x_main__mutmut_12` | commands = parser.add_subparsers(dest='command', required=True) | commands = parser.add_subparsers(dest='COMMAND', required=True) | As above. |
| `ci_scope.x_main__mutmut_36` | planning.add_argument('--base-sha', default='') | planning.add_argument('--base-sha', default='XXXX') | Neither value is a commit id, so both are refused. |
| `ci_scope.x_main__mutmut_39` | planning.add_argument('--sonar', choices=('true', 'false'), default='false') | planning.add_argument('--sonar', choices=('true', 'false'), default=None) | Everything but `true` means that the analysis is off. |
| `ci_scope.x_main__mutmut_42` | planning.add_argument('--sonar', choices=('true', 'false'), default='false') | planning.add_argument('--sonar', choices=('true', 'false'), ) | As above. |
| `ci_scope.x_main__mutmut_49` | planning.add_argument('--sonar', choices=('true', 'false'), default='false') | planning.add_argument('--sonar', choices=('true', 'false'), default='XXfalseXX') | As above. |
| `ci_scope.x_main__mutmut_50` | planning.add_argument('--sonar', choices=('true', 'false'), default='false') | planning.add_argument('--sonar', choices=('true', 'false'), default='FALSE') | As above. |
| `ci_scope.x_main__mutmut_52` | planning.add_argument('--parts', default='', metavar='JSON', | planning.add_argument('--parts', default=None, metavar='JSON', | No part list and an empty one are read alike. |
| `ci_scope.x_main__mutmut_56` | planning.add_argument('--parts', default='', metavar='JSON', | planning.add_argument('--parts', metavar='JSON', | As above. |
| `pr_mutation.x_attach_evidence__mutmut_33` | value = ModuleEvidence(directory, result, result.get('targets', []), executed, | value = ModuleEvidence(None, result, result.get('targets', []), executed, | The path is read by the `rerun` commands only. |
| `pr_mutation.x_attach_evidence__mutmut_51` | records=result.get('_mutants', []), |  | `judge_run` gives every record the evidence of its own module again before anything reads it, and `ModuleEvidence` hands its records to the `rerun` commands only. |
| `pr_mutation.x_attach_evidence__mutmut_54` | value = ModuleEvidence(directory, result, result.get('targets', []), executed, | value = ModuleEvidence(directory, result, result.get('targets', None), executed, | No target list and an empty one are both refused as missing artifacts. |
| `pr_mutation.x_attach_evidence__mutmut_56` | value = ModuleEvidence(directory, result, result.get('targets', []), executed, | value = ModuleEvidence(directory, result, result.get('targets', ), executed, | No target list and an empty one are both refused as missing artifacts. |
| `pr_mutation.x_attach_evidence__mutmut_62` | report_valid=(result.pop('_report_valid', False) | report_valid=(result.pop('_report_valid', None) | `None` and `False` are both no valid report. |
| `pr_mutation.x_attach_evidence__mutmut_80` | records=result.get('_mutants', []), | records=result.get(None, []), | `judge_run` gives every record the evidence of its own module again before anything reads it, and `ModuleEvidence` hands its records to the `rerun` commands only. |
| `pr_mutation.x_attach_evidence__mutmut_84` | records=result.get('_mutants', []), | records=result.get('XX_mutantsXX', []), | `judge_run` gives every record the evidence of its own module again before anything reads it, and `ModuleEvidence` hands its records to the `rerun` commands only. |
| `pr_mutation.x_attach_evidence__mutmut_85` | records=result.get('_mutants', []), | records=result.get('_MUTANTS', []), | `judge_run` gives every record the evidence of its own module again before anything reads it, and `ModuleEvidence` hands its records to the `rerun` commands only. |
| `pr_mutation.x_attach_evidence__mutmut_97` | record['evidence'] = evidence | record['evidence'] = None | `judge_run` gives every record the evidence of its own module again before anything reads it, and `ModuleEvidence` hands its records to the `rerun` commands only. |
| `pr_mutation.x_attach_evidence__mutmut_98` | record['evidence'] = evidence | record['XXevidenceXX'] = evidence | `judge_run` gives every record the evidence of its own module again before anything reads it, and `ModuleEvidence` hands its records to the `rerun` commands only. |
| `pr_mutation.x_attach_evidence__mutmut_99` | record['evidence'] = evidence | record['EVIDENCE'] = evidence | `judge_run` gives every record the evidence of its own module again before anything reads it, and `ModuleEvidence` hands its records to the `rerun` commands only. |
| `pr_mutation.x_attach_evidence__mutmut_111` | resolve_empty_scope(result, index, evidence) | resolve_empty_scope(result, None, evidence) | The index is not read, because an empty scope has no mutant to place. |
| `pr_mutation.x_divide__mutmut_19` | size = max(size, -(-sum(map(len, lines.values())) // limit)) | size = max(size, +(-sum(map(len, lines.values())) // limit)) | The loop raises the size one by one until the parts fit; no smaller size than this start can fit, so the start only saves steps. |
| `pr_mutation.x_divide__mutmut_21` | size = max(size, -(-sum(map(len, lines.values())) // limit)) | size = max(size, -(+sum(map(len, lines.values())) // limit)) | The loop raises the size one by one until the parts fit; no smaller size than this start can fit, so the start only saves steps. |
| `pr_mutation.x_divide__mutmut_29` | if len(numbers) > size: | if len(numbers) >= size: | A module of exactly the size fills one part either way; only the number of that part can change. |
| `pr_mutation.x_part_identity__mutmut_7` | return {'part': part, 'of': count, 'revision': current_commit(root), | return {'XXpartXX': part, 'of': count, 'revision': current_commit(root), | The part and the judge build the identity with the same function and compare it whole, so the name of a key does not matter. |
| `pr_mutation.x_part_identity__mutmut_8` | return {'part': part, 'of': count, 'revision': current_commit(root), | return {'PART': part, 'of': count, 'revision': current_commit(root), | The part and the judge build the identity with the same function and compare it whole, so the name of a key does not matter. |
| `pr_mutation.x_part_identity__mutmut_9` | return {'part': part, 'of': count, 'revision': current_commit(root), | return {'part': part, 'XXofXX': count, 'revision': current_commit(root), | The part and the judge build the identity with the same function and compare it whole, so the name of a key does not matter. |
| `pr_mutation.x_part_identity__mutmut_10` | return {'part': part, 'of': count, 'revision': current_commit(root), | return {'part': part, 'OF': count, 'revision': current_commit(root), | The part and the judge build the identity with the same function and compare it whole, so the name of a key does not matter. |
| `pr_mutation.x_part_identity__mutmut_11` | return {'part': part, 'of': count, 'revision': current_commit(root), | return {'part': part, 'of': count, 'XXrevisionXX': current_commit(root), | The part and the judge build the identity with the same function and compare it whole, so the name of a key does not matter. |
| `pr_mutation.x_part_identity__mutmut_12` | return {'part': part, 'of': count, 'revision': current_commit(root), | return {'part': part, 'of': count, 'REVISION': current_commit(root), | The part and the judge build the identity with the same function and compare it whole, so the name of a key does not matter. |
| `pr_mutation.x_part_identity__mutmut_14` | 'selection': hashlib.sha256(selection.encode()).hexdigest()} | 'XXselectionXX': hashlib.sha256(selection.encode()).hexdigest()} | The part and the judge build the identity with the same function and compare it whole, so the name of a key does not matter. |
| `pr_mutation.x_part_identity__mutmut_15` | 'selection': hashlib.sha256(selection.encode()).hexdigest()} | 'SELECTION': hashlib.sha256(selection.encode()).hexdigest()} | The part and the judge build the identity with the same function and compare it whole, so the name of a key does not matter. |
| `pr_mutation.x_judge__mutmut_22` | results, unusable = [], CompletionEvidence({'unfinished': COMPLETION_FACTS['unfinished']}) | results, unusable = [], CompletionEvidence(None) | The value is looked up by target class, and an unusable part has none; its state `error` already fails the run. |
| `pr_mutation.x_judge__mutmut_23` | results, unusable = [], CompletionEvidence({'unfinished': COMPLETION_FACTS['unfinished']}) | results, unusable = [], CompletionEvidence({'XXunfinishedXX': COMPLETION_FACTS['unfinished']}) | The value is looked up by target class, and an unusable part has none; its state `error` already fails the run. |
| `pr_mutation.x_judge__mutmut_24` | results, unusable = [], CompletionEvidence({'unfinished': COMPLETION_FACTS['unfinished']}) | results, unusable = [], CompletionEvidence({'UNFINISHED': COMPLETION_FACTS['unfinished']}) | The value is looked up by target class, and an unusable part has none; its state `error` already fails the run. |

## Equivalent (text encoding): 18

The mutant names UTF-8 in another case, or leaves the encoding to the locale, which is UTF-8 on every runner of the workflow; `text=None` or `False` stays text mode because an encoding is given.

| Mutant | Original | Mutated |
|---|---|---|
| `ci_scope.x_git__mutmut_4` | text=True, encoding='utf-8').stdout | text=None, encoding='utf-8').stdout |
| `ci_scope.x_git__mutmut_5` | text=True, encoding='utf-8').stdout | text=True, encoding=None).stdout |
| `ci_scope.x_git__mutmut_9` | text=True, encoding='utf-8').stdout | encoding='utf-8').stdout |
| `ci_scope.x_git__mutmut_10` | text=True, encoding='utf-8').stdout | text=True, ).stdout |
| `ci_scope.x_git__mutmut_18` | text=True, encoding='utf-8').stdout | text=False, encoding='utf-8').stdout |
| `ci_scope.x_git__mutmut_20` | text=True, encoding='utf-8').stdout | text=True, encoding='UTF-8').stdout |
| `ci_scope.x_read_modules__mutmut_2` | settings = (root / 'settings.gradle').read_text(encoding='utf-8') | settings = (root / 'settings.gradle').read_text(encoding=None) |
| `ci_scope.x_read_modules__mutmut_7` | settings = (root / 'settings.gradle').read_text(encoding='utf-8') | settings = (root / 'settings.gradle').read_text(encoding='UTF-8') |
| `ci_scope.x_read_modules__mutmut_44` | script = (root / directory / 'build.gradle').read_text(encoding='utf-8') | script = (root / directory / 'build.gradle').read_text(encoding=None) |
| `ci_scope.x_read_modules__mutmut_50` | script = (root / directory / 'build.gradle').read_text(encoding='utf-8') | script = (root / directory / 'build.gradle').read_text(encoding='UTF-8') |
| `ci_scope.x_read_modules__mutmut_77` | literals \|= named_paths(root, source.read_text(encoding='utf-8')) | literals \|= named_paths(root, source.read_text(encoding=None)) |
| `ci_scope.x_read_modules__mutmut_79` | literals \|= named_paths(root, source.read_text(encoding='utf-8')) | literals \|= named_paths(root, source.read_text(encoding='UTF-8')) |
| `ci_scope.x_append__mutmut_3` | with open(path, 'a', encoding='utf-8') as stream: | with open(path, 'a', encoding=None) as stream: |
| `ci_scope.x_append__mutmut_6` | with open(path, 'a', encoding='utf-8') as stream: | with open(path, 'a', ) as stream: |
| `ci_scope.x_append__mutmut_10` | with open(path, 'a', encoding='utf-8') as stream: | with open(path, 'a', encoding='UTF-8') as stream: |
| `ci_scope.x_run_verdict__mutmut_31` | encoding='utf-8') | encoding=None) |
| `ci_scope.x_run_verdict__mutmut_33` | encoding='utf-8') | ) |
| `ci_scope.x_run_verdict__mutmut_47` | encoding='utf-8') | encoding='UTF-8') |

## Equivalent (JSON layout): 9

Only the indentation of the JSON changes. Readers parse it.

| Mutant | Original | Mutated |
|---|---|---|
| `ci_scope.x_run_plan__mutmut_29` | print(json.dumps(plan, indent=2)) | print(json.dumps(plan, indent=None)) |
| `ci_scope.x_run_plan__mutmut_31` | print(json.dumps(plan, indent=2)) | print(json.dumps(plan, )) |
| `ci_scope.x_run_plan__mutmut_32` | print(json.dumps(plan, indent=2)) | print(json.dumps(plan, indent=3)) |
| `ci_scope.x_run_verdict__mutmut_36` | args.output.write_text(json.dumps({'passed': not failing, 'checks': checks}, indent=2) + '\n', | args.output.write_text(json.dumps({'passed': not failing, 'checks': checks}, indent=None) + '\n', |
| `ci_scope.x_run_verdict__mutmut_38` | args.output.write_text(json.dumps({'passed': not failing, 'checks': checks}, indent=2) + '\n', | args.output.write_text(json.dumps({'passed': not failing, 'checks': checks}, ) + '\n', |
| `ci_scope.x_run_verdict__mutmut_44` | args.output.write_text(json.dumps({'passed': not failing, 'checks': checks}, indent=2) + '\n', | args.output.write_text(json.dumps({'passed': not failing, 'checks': checks}, indent=3) + '\n', |
| `pr_mutation.x_run_part__mutmut_60` | json.dumps(part_identity(root, selected, changed, number, count), indent=2) + '\n') | json.dumps(part_identity(root, selected, changed, number, count), indent=None) + '\n') |
| `pr_mutation.x_run_part__mutmut_62` | json.dumps(part_identity(root, selected, changed, number, count), indent=2) + '\n') | json.dumps(part_identity(root, selected, changed, number, count), ) + '\n') |
| `pr_mutation.x_run_part__mutmut_73` | json.dumps(part_identity(root, selected, changed, number, count), indent=2) + '\n') | json.dumps(part_identity(root, selected, changed, number, count), indent=3) + '\n') |

## Equivalent (wording): 69

CONV-207, CONV-501 and CONV-502 fix the states, the reasons a check carries and the exit status. Letter case, headings, the separators of a printed list or table, help texts, the wording of an error and the copy of the summary in the log are not specified, and the mutant changes nothing else.

| Mutant | Original | Mutated |
|---|---|---|
| `ci_scope.x_changed_paths__mutmut_8` | raise ValueError('--base-sha must be a full commit id') | raise ValueError(None) |
| `ci_scope.x_changed_paths__mutmut_9` | raise ValueError('--base-sha must be a full commit id') | raise ValueError('XX--base-sha must be a full commit idXX') |
| `ci_scope.x_changed_paths__mutmut_10` | raise ValueError('--base-sha must be a full commit id') | raise ValueError('--BASE-SHA MUST BE A FULL COMMIT ID') |
| `ci_scope.x_read_modules__mutmut_36` | raise ValueError('settings.gradle names a project without a literal directory: ' | raise ValueError('SETTINGS.GRADLE NAMES A PROJECT WITHOUT A LITERAL DIRECTORY: ' |
| `ci_scope.x_read_modules__mutmut_38` | + ', '.join(sorted(included ^ set(directories)))) | + 'XX, XX'.join(sorted(included ^ set(directories)))) |
| `ci_scope.x_absence__mutmut_13` | return 'the analysis is not enabled for this event' | return 'XXthe analysis is not enabled for this eventXX' |
| `ci_scope.x_absence__mutmut_17` | return 'one analysis holds the whole change (CONV-207)' | return 'XXone analysis holds the whole change (CONV-207)XX' |
| `ci_scope.x_absence__mutmut_18` | return 'one analysis holds the whole change (CONV-207)' | return 'one analysis holds the whole change (conv-207)' |
| `ci_scope.x_absence__mutmut_19` | return 'one analysis holds the whole change (CONV-207)' | return 'ONE ANALYSIS HOLDS THE WHOLE CHANGE (CONV-207)' |
| `ci_scope.x_format_plan__mutmut_2` | lines = ['## Jobs of this run (CONV-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] | lines = ['XX## Jobs of this run (CONV-501)XX', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] |
| `ci_scope.x_format_plan__mutmut_3` | lines = ['## Jobs of this run (CONV-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] | lines = ['## jobs of this run (conv-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] |
| `ci_scope.x_format_plan__mutmut_4` | lines = ['## Jobs of this run (CONV-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] | lines = ['## JOBS OF THIS RUN (CONV-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] |
| `ci_scope.x_format_plan__mutmut_5` | lines = ['## Jobs of this run (CONV-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] | lines = ['## Jobs of this run (CONV-501)', 'XXXX', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] |
| `ci_scope.x_format_plan__mutmut_6` | lines = ['## Jobs of this run (CONV-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] | lines = ['## Jobs of this run (CONV-501)', '', 'XX\| Job \| Runs \| Why \|XX', '\|---\|---\|---\|'] |
| `ci_scope.x_format_plan__mutmut_7` | lines = ['## Jobs of this run (CONV-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] | lines = ['## Jobs of this run (CONV-501)', '', '\| job \| runs \| why \|', '\|---\|---\|---\|'] |
| `ci_scope.x_format_plan__mutmut_8` | lines = ['## Jobs of this run (CONV-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] | lines = ['## Jobs of this run (CONV-501)', '', '\| JOB \| RUNS \| WHY \|', '\|---\|---\|---\|'] |
| `ci_scope.x_format_plan__mutmut_9` | lines = ['## Jobs of this run (CONV-501)', '', '\| Job \| Runs \| Why \|', '\|---\|---\|---\|'] | lines = ['## Jobs of this run (CONV-501)', '', '\| Job \| Runs \| Why \|', 'XX\|---\|---\|---\|XX'] |
| `ci_scope.x_format_plan__mutmut_37` | return '\n'.join(lines) + '\n' | return 'XX\nXX'.join(lines) + '\n' |
| `ci_scope.x_format_plan__mutmut_38` | return '\n'.join(lines) + '\n' | return '\n'.join(lines) + 'XX\nXX' |
| `ci_scope.x_judge__mutmut_11` | raise ValueError('the plan, the results and the job table name different jobs: ' | raise ValueError('THE PLAN, THE RESULTS AND THE JOB TABLE NAME DIFFERENT JOBS: ' |
| `ci_scope.x_judge__mutmut_13` | + ', '.join(sorted((set(plan) ^ set(results)) \| (set(plan) ^ set(JOBS))))) | + 'XX, XX'.join(sorted((set(plan) ^ set(results)) \| (set(plan) ^ set(JOBS))))) |
| `ci_scope.x_judge__mutmut_44` | state, reason = FAILED, 'see the job' | state, reason = FAILED, 'XXsee the jobXX' |
| `ci_scope.x_judge__mutmut_45` | state, reason = FAILED, 'see the job' | state, reason = FAILED, 'SEE THE JOB' |
| `ci_scope.x_format_verdict__mutmut_22` | for state in (PASSED, LEFT_OUT, FAILED, NOT_JUDGED)) + '.', '', | for state in (PASSED, LEFT_OUT, FAILED, NOT_JUDGED)) + '.', 'XXXX', |
| `ci_scope.x_format_verdict__mutmut_23` | '\| Check \| State \| Why \|', '\|---\|---\|---\|'] | 'XX\| Check \| State \| Why \|XX', '\|---\|---\|---\|'] |
| `ci_scope.x_format_verdict__mutmut_24` | '\| Check \| State \| Why \|', '\|---\|---\|---\|'] | '\| check \| state \| why \|', '\|---\|---\|---\|'] |
| `ci_scope.x_format_verdict__mutmut_25` | '\| Check \| State \| Why \|', '\|---\|---\|---\|'] | '\| CHECK \| STATE \| WHY \|', '\|---\|---\|---\|'] |
| `ci_scope.x_format_verdict__mutmut_26` | '\| Check \| State \| Why \|', '\|---\|---\|---\|'] | '\| Check \| State \| Why \|', 'XX\|---\|---\|---\|XX'] |
| `ci_scope.x_format_verdict__mutmut_58` | return '\n'.join(lines) + '\n' | return '\n'.join(lines) + 'XX\nXX' |
| `ci_scope.x_run_verdict__mutmut_21` | plan = {name: {'run': True, 'reason': 'there is no plan'} for name in JOBS} | plan = {name: {'run': True, 'reason': 'XXthere is no planXX'} for name in JOBS} |
| `ci_scope.x_run_verdict__mutmut_22` | plan = {name: {'run': True, 'reason': 'there is no plan'} for name in JOBS} | plan = {name: {'run': True, 'reason': 'THERE IS NO PLAN'} for name in JOBS} |
| `ci_scope.x_run_verdict__mutmut_53` | print(text) | print(None) |
| `ci_scope.x_main__mutmut_2` | parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0]) | parser = argparse.ArgumentParser(description=None) |
| `ci_scope.x_main__mutmut_3` | parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0]) | parser = argparse.ArgumentParser(description=__doc__.split(None)[0]) |
| `ci_scope.x_main__mutmut_4` | parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0]) | parser = argparse.ArgumentParser(description=__doc__.split('XX\n\nXX')[0]) |
| `ci_scope.x_main__mutmut_5` | parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0]) | parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[1]) |
| `ci_scope.x_main__mutmut_16` | planning = commands.add_parser('plan', help='decide which jobs run') | planning = commands.add_parser('plan', help=None) |
| `ci_scope.x_main__mutmut_18` | planning = commands.add_parser('plan', help='decide which jobs run') | planning = commands.add_parser('plan', ) |
| `ci_scope.x_main__mutmut_21` | planning = commands.add_parser('plan', help='decide which jobs run') | planning = commands.add_parser('plan', help='XXdecide which jobs runXX') |
| `ci_scope.x_main__mutmut_22` | planning = commands.add_parser('plan', help='decide which jobs run') | planning = commands.add_parser('plan', help='DECIDE WHICH JOBS RUN') |
| `ci_scope.x_main__mutmut_53` | planning.add_argument('--parts', default='', metavar='JSON', | planning.add_argument('--parts', default='', metavar=None, |
| `ci_scope.x_main__mutmut_54` | help='what `pr_mutation.py parts` printed; empty when it did not run') | help=None) |
| `ci_scope.x_main__mutmut_57` | planning.add_argument('--parts', default='', metavar='JSON', help='what `pr_mutation.py parts` printed; empty when it did not run') | planning.add_argument('--parts', default='', help='what `pr_mutation.py parts` printed; empty when it did not run') |
| `ci_scope.x_main__mutmut_58` | help='what `pr_mutation.py parts` printed; empty when it did not run') | ) |
| `ci_scope.x_main__mutmut_62` | planning.add_argument('--parts', default='', metavar='JSON', | planning.add_argument('--parts', default='', metavar='XXJSONXX', |
| `ci_scope.x_main__mutmut_63` | planning.add_argument('--parts', default='', metavar='JSON', | planning.add_argument('--parts', default='', metavar='json', |
| `ci_scope.x_main__mutmut_64` | help='what `pr_mutation.py parts` printed; empty when it did not run') | help='XXwhat `pr_mutation.py parts` printed; empty when it did not runXX') |
| `ci_scope.x_main__mutmut_65` | help='what `pr_mutation.py parts` printed; empty when it did not run') | help='WHAT `PR_MUTATION.PY PARTS` PRINTED; EMPTY WHEN IT DID NOT RUN') |
| `ci_scope.x_main__mutmut_79` | verdict = commands.add_parser('verdict', help='compare the plan with the results in NEEDS') | verdict = commands.add_parser('verdict', help=None) |
| `ci_scope.x_main__mutmut_81` | verdict = commands.add_parser('verdict', help='compare the plan with the results in NEEDS') | verdict = commands.add_parser('verdict', ) |
| `ci_scope.x_main__mutmut_84` | verdict = commands.add_parser('verdict', help='compare the plan with the results in NEEDS') | verdict = commands.add_parser('verdict', help='XXcompare the plan with the results in NEEDSXX') |
| `ci_scope.x_main__mutmut_85` | verdict = commands.add_parser('verdict', help='compare the plan with the results in NEEDS') | verdict = commands.add_parser('verdict', help='compare the plan with the results in needs') |
| `ci_scope.x_main__mutmut_86` | verdict = commands.add_parser('verdict', help='compare the plan with the results in NEEDS') | verdict = commands.add_parser('verdict', help='COMPARE THE PLAN WITH THE RESULTS IN NEEDS') |
| `ci_scope.x_main__mutmut_100` | help='a job whose failure is reported and does not fail the verdict') | help=None) |
| `ci_scope.x_main__mutmut_105` | help='a job whose failure is reported and does not fail the verdict') | ) |
| `ci_scope.x_main__mutmut_111` | help='a job whose failure is reported and does not fail the verdict') | help='XXa job whose failure is reported and does not fail the verdictXX') |
| `ci_scope.x_main__mutmut_112` | help='a job whose failure is reported and does not fail the verdict') | help='A JOB WHOSE FAILURE IS REPORTED AND DOES NOT FAIL THE VERDICT') |
| `pr_mutation.x_divide__mutmut_6` | raise ValueError('A part needs at least one line, and a job at least one part') | raise ValueError(None) |
| `pr_mutation.x_divide__mutmut_7` | raise ValueError('A part needs at least one line, and a job at least one part') | raise ValueError('XXA part needs at least one line, and a job at least one partXX') |
| `pr_mutation.x_divide__mutmut_8` | raise ValueError('A part needs at least one line, and a job at least one part') | raise ValueError('a part needs at least one line, and a job at least one part') |
| `pr_mutation.x_divide__mutmut_9` | raise ValueError('A part needs at least one line, and a job at least one part') | raise ValueError('A PART NEEDS AT LEAST ONE LINE, AND A JOB AT LEAST ONE PART') |
| `pr_mutation.x_parse_part__mutmut_14` | raise argparse.ArgumentTypeError(f'a part is written K/N with K at most N, not {text!r}') | raise argparse.ArgumentTypeError(None) |
| `pr_mutation.x_read_part__mutmut_18` | raise ValueError('it does not report exactly its modules') | raise ValueError('XXit does not report exactly its modulesXX') |
| `pr_mutation.x_unmeasured_mutants__mutmut_50` | 'line and no part measured it') | 'XXline and no part measured itXX') |
| `pr_mutation.x_judge__mutmut_46` | raise ValueError('it left no evidence') | raise ValueError('XXit left no evidenceXX') |
| `pr_mutation.x_judge__mutmut_80` | raise ValueError('Evidence of no part of this change: ' + ', '.join(sorted(directories))) | raise ValueError('XXEvidence of no part of this change: XX' + ', '.join(sorted(directories))) |
| `pr_mutation.x_judge__mutmut_81` | raise ValueError('Evidence of no part of this change: ' + ', '.join(sorted(directories))) | raise ValueError('evidence of no part of this change: ' + ', '.join(sorted(directories))) |
| `pr_mutation.x_judge__mutmut_82` | raise ValueError('Evidence of no part of this change: ' + ', '.join(sorted(directories))) | raise ValueError('EVIDENCE OF NO PART OF THIS CHANGE: ' + ', '.join(sorted(directories))) |
| `pr_mutation.x_judge__mutmut_84` | raise ValueError('Evidence of no part of this change: ' + ', '.join(sorted(directories))) | raise ValueError('Evidence of no part of this change: ' + 'XX, XX'.join(sorted(directories))) |

## Integration checks

The smoke-script inputs extend `affected_by`, which had no surviving mutants above. The
reviewed functions with survivors retain their bodies. Replacing the smoke input membership
test with `False` or reversing it fails `RuleTest`. Removing or inverting the list filter in
`spec_trace.matrix_combinations` fails `LaneTest.test_matrix_axes` on dynamic entries.
