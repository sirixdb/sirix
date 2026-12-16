# Mutation dispositions of the DCO sign-off check (mutmut)

Self-mutation record for [`dco_signoff.py`](../dco_signoff.py), kept by the rules of the Java lane
([CONV-103](../../../spec/CONV-conventions.md#conv-103--specification-before-implementation),
[CONV-201](../../../spec/CONV-conventions.md#conv-201--mutation-disposition-record)) and of the
[sibling record](MUTATION_DISPOSITIONS_PRIVATE_TEXT_GATE.md): every surviving mutant is killed by a
behaviour test, removed with code that had no observable effect, or listed below as equivalent with
its reason. No test was written to kill a mutant; each round's survivors were read as a question
about unasserted behaviour, and the answer was a behaviour test derived from the requirement it
belongs to.

Run: mutmut 3.8.1 against `dco_signoff.py` (blob `1025dff17b77d135d551af249f8dd521475ac93a`) and
`tests/test_dco_signoff.py` (blob `d1ffa6670e5d7b57bb2cd275e5d1de86bfedee90`), its 62 tests, with
`source_paths = dco_signoff.py`, inside a user scope capped at `MemoryMax=3G`, `MemorySwapMax=0`,
`OOMPolicy=continue`, two children. Totals: **417 mutants, 375 killed, 42 survived**, 0 timeouts,
0 killed by the memory cap, 0 without a covering test. The two blob IDs identify the exact revision
measured; run `git hash-object` on either file to check it against this record. Every line of the
script is new in this change, so every survivor is listed here. Mutant names are mutmut's and are
valid for those blobs only.

Reproduce: copy `dco_signoff.py` and `tests/` into a scratch project with
`[mutmut] source_paths = dco_signoff.py` in `setup.cfg`, place the repository's `DCO` file three
levels above the copied script and another one level higher up the same path (`DcoFile` reads it
from the repository root, and mutmut runs the tests one directory deeper under `mutants/`), then run
`mutmut run` inside the capped scope:
`systemd-run --user --scope -p MemoryMax=3G -p MemorySwapMax=0 -p OOMPolicy=continue mutmut run --max-children 2`.

## First round: what the survivors asked, and what answered them

The first run left 54 survivors of 424. None was answered by a test aimed at a mutant; each was read
as behaviour the suite did not yet assert, or as code with no observable effect:

- Answered by behaviour tests derived from the requirements: that commits after a merge are still
  checked (DCO-4; the suite's merges were all last, so stopping at a merge went unnoticed); that the
  surface counts several merges (DCO-8); that a configured `trailer.separators` cannot make
  `Signed-off-by=` a sign-off, and that a signed commit reads like any other when
  `log.showSignature` is set, which without `--no-show-signature` prints `No signature` into the
  record and corrupts the commit ID (DCO-2); that git error text which is not UTF-8 still fails
  closed naming the status (DCO-7); and that without `GITHUB_TOKEN` the account lookup sends no
  `Authorization` header (DCO-3).
- Removed as having no observable effect (CONV-103 resolution 4): `--no-use-mailmap`, because the
  format reads `%ae`, which never applies a `.mailmap` (both mailmap tests still assert that), and
  `--no-color`, because the format holds no colour placeholder. The newline stripping of each
  record went with the switch to `git log -z`, whose records end in a NUL and carry no newline.

What remains below changes wording, help text, or nothing observable at all.

## equivalent (wording): 7

DCO-4 and DCO-7 fix what a message must carry: for a failing commit its short SHA, its subject and the reason, and for a refusal that fails closed its cause. The words around those elements, their letter case and an added `XX` decoration are not specified. Each mutant below keeps every specified element (the failing commit's short SHA, the git command, the HTTP status, the field counts) and changes only that wording, so no specified behaviour differs for any input.

| Mutant | Original | Mutated |
|---|---|---|
| `x__git__mutmut_41` | `raise GateError('the output of git %s is not valid UTF-8, so it cannot be checked'` | `raise GateError('XXthe output of git %s is not valid UTF-8, so it cannot be checkedXX'` |
| `x_parse_commits__mutmut_10` | `raise GateError('a git log record has %d fields instead of %d, so it cannot be checked'` | `raise GateError('XXa git log record has %d fields instead of %d, so it cannot be checkedXX'` |
| `x_github_login_resolver__mutmut_44` | `raise GateError('looking up the GitHub account of commit %s failed: HTTP %d'` | `raise GateError('XXlooking up the GitHub account of commit %s failed: HTTP %dXX'` |
| `x_github_login_resolver__mutmut_49` | `raise GateError('looking up the GitHub account of commit %s failed: %s'` | `raise GateError('XXlooking up the GitHub account of commit %s failed: %sXX'` |
| `x_github_login_resolver__mutmut_50` | `raise GateError('looking up the GitHub account of commit %s failed: %s'` | `raise GateError('looking up the github account of commit %s failed: %s'` |
| `x_github_login_resolver__mutmut_60` | `raise GateError('looking up the GitHub account of commit %s did not return that commit'` | `raise GateError('XXlooking up the GitHub account of commit %s did not return that commitXX'` |
| `x_github_login_resolver__mutmut_61` | `raise GateError('looking up the GitHub account of commit %s did not return that commit'` | `raise GateError('looking up the github account of commit %s did not return that commit'` |

## equivalent (command-line help text): 24

DCO-8 specifies what a run prints; the argument parser's description and the per-option help texts are not specified behaviour, and rewording or dropping one leaves every exit status and every reported commit unchanged. What is specified - that the command, `--base-sha` and `--head-sha` are required - is held by `FailClosed.test_missing_arguments_are_refused_by_the_command_line`, which kills the mutants that make any of them optional.

| Mutant | Original | Mutated |
|---|---|---|
| `x_main__mutmut_2` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=None)` |
| `x_main__mutmut_3` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split(None)[0])` |
| `x_main__mutmut_4` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split('XX\nXX')[0])` |
| `x_main__mutmut_5` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])` | `parser = argparse.ArgumentParser(description=__doc__.split('\n')[1])` |
| `x_main__mutmut_11` | `check_command = commands.add_parser('check', help='require a sign-off on every commit')` | `check_command = commands.add_parser('check', help=None)` |
| `x_main__mutmut_13` | `check_command = commands.add_parser('check', help='require a sign-off on every commit')` | `check_command = commands.add_parser('check', )` |
| `x_main__mutmut_16` | `check_command = commands.add_parser('check', help='require a sign-off on every commit')` | `check_command = commands.add_parser('check', help='XXrequire a sign-off on every commitXX')` |
| `x_main__mutmut_17` | `check_command = commands.add_parser('check', help='require a sign-off on every commit')` | `check_command = commands.add_parser('check', help='REQUIRE A SIGN-OFF ON EVERY COMMIT')` |
| `x_main__mutmut_20` | `help='the base commit of the pull request')` | `help=None)` |
| `x_main__mutmut_23` | `help='the base commit of the pull request')` | `)` |
| `x_main__mutmut_27` | `help='the base commit of the pull request')` | `help='XXthe base commit of the pull requestXX')` |
| `x_main__mutmut_28` | `help='the base commit of the pull request')` | `help='THE BASE COMMIT OF THE PULL REQUEST')` |
| `x_main__mutmut_31` | `help='the head commit of the pull request')` | `help=None)` |
| `x_main__mutmut_34` | `help='the head commit of the pull request')` | `)` |
| `x_main__mutmut_38` | `help='the head commit of the pull request')` | `help='XXthe head commit of the pull requestXX')` |
| `x_main__mutmut_39` | `help='the head commit of the pull request')` | `help='THE HEAD COMMIT OF THE PULL REQUEST')` |
| `x_main__mutmut_41` | `help='owner/name, to look up the GitHub account of a commit '` | `help=None)` |
| `x_main__mutmut_43` | `help='owner/name, to look up the GitHub account of a commit '` | `)` |
| `x_main__mutmut_46` | `help='owner/name, to look up the GitHub account of a commit '` | `help='XXowner/name, to look up the GitHub account of a commit XX'` |
| `x_main__mutmut_47` | `help='owner/name, to look up the GitHub account of a commit '` | `help='owner/name, to look up the github account of a commit '` |
| `x_main__mutmut_48` | `help='owner/name, to look up the GitHub account of a commit '` | `help='OWNER/NAME, TO LOOK UP THE GITHUB ACCOUNT OF A COMMIT '` |
| `x_main__mutmut_49` | `'(token from GITHUB_TOKEN)')` | `'XX(token from GITHUB_TOKEN)XX')` |
| `x_main__mutmut_50` | `'(token from GITHUB_TOKEN)')` | `'(token from github_token)')` |
| `x_main__mutmut_51` | `'(token from GITHUB_TOKEN)')` | `'(TOKEN FROM GITHUB_TOKEN)')` |

## equivalent (codec alias): 3

`'utf-8'` and `'UTF-8'` name one codec: Python normalises a codec name before lookup, so the decoded text, the exception raised on bytes that are not UTF-8, and the cost are identical for every input.

| Mutant | Original | Mutated |
|---|---|---|
| `x__git__mutmut_33` | `completed.stderr.decode('utf-8', 'replace').strip()))` | `completed.stderr.decode('UTF-8', 'replace').strip()))` |
| `x__git__mutmut_38` | `return completed.stdout.decode('utf-8')` | `return completed.stdout.decode('UTF-8')` |
| `x_github_login_resolver__mutmut_41` | `payload = json.loads(response.read().decode('utf-8'))` | `payload = json.loads(response.read().decode('UTF-8'))` |

## equivalent (case-insensitive names): 5

Two names are case-insensitive where they are used. A git configuration key's section and variable name are case-insensitive, so `-c TRAILER.SEPARATORS=:` sets the same variable as `-c trailer.separators=:` (the variable itself is held by `MatchingSignOff.test_a_configured_trailer_separator_does_not_widen_what_a_sign_off_is`, which kills the mutant that misspells it). `urllib.request.Request.add_header` stores every header name as `name.capitalize()`, so `accept`, `ACCEPT` and `Accept` send the same header; `AccountLookup.test_the_login_of_the_attributed_account_is_returned` reads both headers back.

| Mutant | Original | Mutated |
|---|---|---|
| `x__git__mutmut_13` | `command = ['git', '-C', str(root), '--no-pager', '-c', 'trailer.separators=:'] + list(arguments)` | `command = ['git', '-C', str(root), '--no-pager', '-c', 'TRAILER.SEPARATORS=:'] + list(arguments)` |
| `x_github_login_resolver__mutmut_17` | `request.add_header('Accept', 'application/vnd.github+json')` | `request.add_header('accept', 'application/vnd.github+json')` |
| `x_github_login_resolver__mutmut_18` | `request.add_header('Accept', 'application/vnd.github+json')` | `request.add_header('ACCEPT', 'application/vnd.github+json')` |
| `x_github_login_resolver__mutmut_26` | `request.add_header('Authorization', 'Bearer ' + token)` | `request.add_header('authorization', 'Bearer ' + token)` |
| `x_github_login_resolver__mutmut_27` | `request.add_header('Authorization', 'Bearer ' + token)` | `request.add_header('AUTHORIZATION', 'Bearer ' + token)` |

## equivalent (absent token): 2

Without `GITHUB_TOKEN` the resolver receives `''` from the original and `None` from either mutant. Its only use of the token is `if token:`, which is false for both, so no `Authorization` header is sent either way; `AccountLookup.test_without_a_token_in_the_environment_the_lookup_is_unauthenticated` asserts that and kills the mutant that substitutes a non-empty default.

| Mutant | Original | Mutated |
|---|---|---|
| `x_main__mutmut_65` | `os.environ.get('GITHUB_TOKEN', ''))` | `os.environ.get('GITHUB_TOKEN', None))` |
| `x_main__mutmut_67` | `os.environ.get('GITHUB_TOKEN', ''))` | `os.environ.get('GITHUB_TOKEN', ))` |

## equivalent (the trailing empty record): 1

`git log -z` ends every record with a NUL, so splitting its output on NUL yields exactly one empty element, the last one, and an empty range yields only that element. `continue` and `break` therefore both end the loop at the same point for every output git can produce: no record follows an empty one.

| Mutant | Original | Mutated |
|---|---|---|
| `x_parse_commits__mutmut_4` | `continue` | `break` |
