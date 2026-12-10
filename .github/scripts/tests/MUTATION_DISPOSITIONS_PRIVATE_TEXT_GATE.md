# Mutation dispositions of the private-text gate (mutmut)

Self-mutation record for [`private_text_gate.py`](../private_text_gate.py), kept by the rules of
the Java lane ([CONV-103](../../../spec/CONV-conventions.md#conv-103--specification-before-implementation),
[CONV-201](../../../spec/CONV-conventions.md#conv-201--mutation-disposition-record)) and of the
[sibling record](MUTATION_DISPOSITIONS.md): every surviving mutant on a line this change wrote is
killed by a behaviour test, removed with code that had no observable effect, or listed below as
equivalent with its reason. No test was written to kill a mutant; each round's survivors were read
as a question about unasserted behaviour, and the answer was a behaviour test derived from the
requirement it belongs to.

Run: mutmut 3.8.1 against `private_text_gate.py` (blob `8bd176b05f2e7a6a704e14f02d54e074c78139df`) and
`tests/test_private_text_gate.py` (blob `dcd2353ab39b5bbfaaf403669cf25969ebbeedaf`), its 92 tests, with
`source_paths = private_text_gate.py`. Totals: **514 mutants, 469 killed, 45 survived**, 0
timeouts, 0 without a covering test. The two blob IDs identify the exact revision measured; run
`git hash-object` on either file to check it against this record. Every line of the script is a
line this change wrote, so every survivor is listed here. Mutant names are mutmut's and are valid
for those blobs only.

Reproduce: copy `private_text_gate.py` and `tests/` into a scratch project with
`[mutmut] source_paths = private_text_gate.py` in `setup.cfg`, place a `.github/` holding
`private-text-terms.txt` and `private-text-allowlist.txt` three levels above the copied script and
another beside the project (the tests read the shipped rule files from the repository root, and
mutmut runs them one directory deeper under `mutants/`), then run `mutmut run`.

## First round: what the survivors asked, and what answered them

The first run left 92 survivors of 544. None was answered by a test aimed at a mutant; each was
read as behaviour the suite did not yet assert, or as code with no observable effect:

- Removed as having no observable effect (CONV-103 resolution 4): the `elif` arm of `added_lines`
  that skipped removal and context lines and did nothing else; `--no-ext-diff` in `changed_paths`,
  which only affects content generation, not `--name-only`; `--no-renames` in `file_diff`, which a
  path-limited diff can never use because it has no second path to pair; and the subparser's
  `dest`, which nothing read back.
- Answered by behaviour tests derived from the requirements: that the report carries each hit's
  reason and token (PTG-107); that a malformed rule line names its file and line, and an
  unreadable title or body names which text it was (PTG-106); that a comment is a comment when it
  is indented, and creates neither a term nor an entry (PTG-103, PTG-108); that an allow-list
  token may hold whitespace, so a spaced term can be allowed (PTG-108); that each added file is
  reported under its own path and the surface counts every file and line (PTG-107); that a file
  whose name matches a branch is still scanned, a replaced line is added content, a renamed file
  is scanned at its new path, and an uncommitted working tree is not the pull request (PTG-105);
  that a skipped binary file stops no other file from being scanned, and a content line that
  reads like git's binary marker is still scanned (PTG-106); that git output which is not UTF-8
  fails closed on either stream (PTG-106); that the reported line is the new-file line of an
  addition inside an existing file (PTG-107); that repository configuration - an external diff
  driver, a textconv filter, forced colour, context width, rename policy - cannot blind the gate
  (PTG-109); and that a missing command or `--base-sha` is refused by the command line (PTG-106).

A later round left two survivors that decorated the `::error` workflow commands with `XX`. Those
are not wording: GitHub reads a workflow command only at the start of a line, and PTG-107 requires
each hit to be reported as an annotation. The assertions were strengthened from "the output
contains this text" to "a line of the output is this annotation", which is what the requirement
says, and both mutants died.

What remains below changes wording, help text or nothing observable at all.

## equivalent (wording): 19

PTG-106 and PTG-107 fix what a message must carry: the cause of a refusal that fails closed, and for a hit its file, its line, its rule ID and the matched token. The words around those elements, their letter case and an added `XX` decoration are not specified. Each mutant below keeps every specified element and changes only that wording, so no specified behaviour differs for any input the contract admits.

| Mutant | Original | Mutated |
|---|---|---|
| `x_read_text__mutmut_7` | `raise GateError('%s: %s cannot be read: %s' % (what, path, error.strerror))` | `raise GateError('XX%s: %s cannot be read: %sXX' % (what, path, error.strerror))` |
| `x_read_text__mutmut_11` | `raise GateError('%s: %s is not valid UTF-8, so its content cannot be scanned'` | `raise GateError('XX%s: %s is not valid UTF-8, so its content cannot be scannedXX'` |
| `x_load_terms__mutmut_7` | `text = read_text(root / TERMS_FILE, 'term file')` | `text = read_text(root / TERMS_FILE, 'XXterm fileXX')` |
| `x_load_terms__mutmut_27` | `raise GateError('%s line %d: a term must hold at least one alphanumeric character'` | `raise GateError('XX%s line %d: a term must hold at least one alphanumeric characterXX'` |
| `x_load_terms__mutmut_33` | `raise GateError('%s holds no term: the check would refuse nothing' % TERMS_FILE)` | `raise GateError('XX%s holds no term: the check would refuse nothingXX' % TERMS_FILE)` |
| `x_load_allowlist__mutmut_14` | `for number, line in enumerate(read_text(path, 'allow-list').split('\n'), start=1):` | `for number, line in enumerate(read_text(path, 'XXallow-listXX').split('\n'), start=1):` |
| `x_load_allowlist__mutmut_15` | `for number, line in enumerate(read_text(path, 'allow-list').split('\n'), start=1):` | `for number, line in enumerate(read_text(path, 'ALLOW-LIST').split('\n'), start=1):` |
| `x_load_allowlist__mutmut_28` | `raise GateError('%s line %d: an entry is "<path> <token>", the path and then the '` | `raise GateError('XX%s line %d: an entry is "<path> <token>", the path and then the XX'` |
| `x_load_allowlist__mutmut_30` | `'exact token it allows there, neither holding whitespace'` | `'XXexact token it allows there, neither holding whitespaceXX'` |
| `x_load_allowlist__mutmut_31` | `'exact token it allows there, neither holding whitespace'` | `'EXACT TOKEN IT ALLOWS THERE, NEITHER HOLDING WHITESPACE'` |
| `x__git__mutmut_21` | `raise GateError('%s failed with status %d: %s'` | `raise GateError('XX%s failed with status %d: %sXX'` |
| `x__git__mutmut_24` | `% (' '.join(arguments), completed.returncode,` | `% ('XX XX'.join(arguments), completed.returncode,` |
| `x__git__mutmut_38` | `raise GateError('the output of "%s" is not valid UTF-8, so it cannot be scanned'` | `raise GateError('XXthe output of "%s" is not valid UTF-8, so it cannot be scannedXX'` |
| `x__git__mutmut_42` | `% ' '.join(arguments))` | `% 'XX XX'.join(arguments))` |
| `x_merge_base__mutmut_4` | `raise GateError('--base-sha must be a full 40-character lowercase hexadecimal commit hash')` | `raise GateError('XX--base-sha must be a full 40-character lowercase hexadecimal commit hashXX')` |
| `x_report__mutmut_3` | `print('scanned %d file(s), %d added line(s), %d added path(s)'` | `print('XXscanned %d file(s), %d added line(s), %d added path(s)XX'` |
| `x_report__mutmut_7` | `print('skipped binary file %s: it has no scannable text' % path)` | `print('XXskipped binary file %s: it has no scannable textXX' % path)` |
| `x_report__mutmut_11` | `print('note: %s allows "%s %s", which nothing in this change matched'` | `print('XXnote: %s allows "%s %s", which nothing in this change matchedXX'` |
| `x_report__mutmut_17` | `print('no private text in the added content')` | `print('XXno private text in the added contentXX')` |

## equivalent (command-line help text): 20

PTG-107 specifies what a run prints; the argument parser's description and the per-option help texts are not specified behaviour, and rewording or dropping one leaves every exit status and every reported hit unchanged. What is specified - that the command and `--base-sha` are required - is held by `FailClosed.test_a_missing_command_or_base_is_refused_by_the_command_line`, which kills the mutants that make either optional.

| Mutant | Original | Mutated |
|---|---|---|
| `x_main__mutmut_2` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=None)` |
| `x_main__mutmut_3` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split(None)[0])` |
| `x_main__mutmut_4` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split('XX\nXX')[0])` |
| `x_main__mutmut_5` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[1])` |
| `x_main__mutmut_11` | `check_command = commands.add_parser('check', help='refuse private text in the added content')` | `check_command = commands.add_parser('check', help=None)` |
| `x_main__mutmut_13` | `check_command = commands.add_parser('check', help='refuse private text in the added content')` | `check_command = commands.add_parser('check', )` |
| `x_main__mutmut_16` | `check_command = commands.add_parser('check', help='refuse private text in the added content')` | `check_command = commands.add_parser('check', help='XXrefuse private text in the added contentXX')` |
| `x_main__mutmut_17` | `check_command = commands.add_parser('check', help='refuse private text in the added content')` | `check_command = commands.add_parser('check', help='REFUSE PRIVATE TEXT IN THE ADDED CONTENT')` |
| `x_main__mutmut_20` | `help='the base commit of the pull request')` | `help=None)` |
| `x_main__mutmut_23` | `help='the base commit of the pull request')` | `)` |
| `x_main__mutmut_27` | `help='the base commit of the pull request')` | `help='XXthe base commit of the pull requestXX')` |
| `x_main__mutmut_28` | `help='the base commit of the pull request')` | `help='THE BASE COMMIT OF THE PULL REQUEST')` |
| `x_main__mutmut_30` | `help='a file holding the pull request title, scanned as well')` | `help=None)` |
| `x_main__mutmut_32` | `help='a file holding the pull request title, scanned as well')` | `)` |
| `x_main__mutmut_35` | `help='a file holding the pull request title, scanned as well')` | `help='XXa file holding the pull request title, scanned as wellXX')` |
| `x_main__mutmut_36` | `help='a file holding the pull request title, scanned as well')` | `help='A FILE HOLDING THE PULL REQUEST TITLE, SCANNED AS WELL')` |
| `x_main__mutmut_38` | `help='a file holding the pull request body, scanned as well')` | `help=None)` |
| `x_main__mutmut_40` | `help='a file holding the pull request body, scanned as well')` | `)` |
| `x_main__mutmut_43` | `help='a file holding the pull request body, scanned as well')` | `help='XXa file holding the pull request body, scanned as wellXX')` |
| `x_main__mutmut_44` | `help='a file holding the pull request body, scanned as well')` | `help='A FILE HOLDING THE PULL REQUEST BODY, SCANNED AS WELL')` |

## equivalent (codec alias): 3

`'utf-8'` and `'UTF-8'` name one codec: Python normalises a codec name before lookup, so the decoded text, the exception raised on bytes that are not UTF-8, and the cost are identical for every input.

| Mutant | Original | Mutated |
|---|---|---|
| `x_read_text__mutmut_4` | `return Path(path).read_bytes().decode('utf-8')` | `return Path(path).read_bytes().decode('UTF-8')` |
| `x__git__mutmut_30` | `completed.stderr.decode('utf-8', 'replace').strip()))` | `completed.stderr.decode('UTF-8', 'replace').strip()))` |
| `x__git__mutmut_35` | `return completed.stdout.decode('utf-8')` | `return completed.stdout.decode('UTF-8')` |

## equivalent (diff-filter status letters): 2

The mutant inserts `X` letters into the `--diff-filter` value. `X` is git's `unknown` change class, which a diff between two commits never reports, so the selected set of paths is the same for every input the contract admits; git accepts the value, which is why the mutant runs at all instead of failing closed.

| Mutant | Original | Mutated |
|---|---|---|
| `x_scan_range__mutmut_14` | `added = changed_paths(root, base, 'A')` | `added = changed_paths(root, base, 'XXAXX')` |
| `x_scan_range__mutmut_37` | `for path in changed_paths(root, base, 'ACMT'):` | `for path in changed_paths(root, base, 'XXACMTXX'):` |

## equivalent (label of an unreachable error): 1

The mutated label reaches the output only through the error raised when the allow-list file cannot be read after `Path.exists()` reported it present. The checkout is static while the check runs, so no input the contract admits reaches that message, and the text of a message is not specified behaviour either.

| Mutant | Original | Mutated |
|---|---|---|
| `x_load_allowlist__mutmut_11` | `for number, line in enumerate(read_text(path, 'allow-list').split('\n'), start=1):` | `for number, line in enumerate(read_text(path, None).split('\n'), start=1):` |

