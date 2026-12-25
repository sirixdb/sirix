# Mutation dispositions of the guard for the frozen format corpus (mutmut)

Self-mutation record for [`frozen_corpus.py`](../frozen_corpus.py), kept by the rules of the
[sibling record](MUTATION_DISPOSITIONS_PRIVATE_TEXT_GATE.md).

Run: mutmut 3.8.1 against `frozen_corpus.py` (blob `d176762813e0cfce4f888a8d6064e23a4c2cf2fe`) and
`tests/test_frozen_corpus.py` (blob `b63cead0f1227ec7b9c8a02fbc24a341d23f7e92`), its 16 tests, with
`source_paths = frozen_corpus.py`, two children. Mutant names are valid for those blobs only.

A first run left 51 survivors of 245. They were read as questions, and answered

- by behaviour tests: a base that does not exist ends the check with an error, a file with a name git
  would quote is refused, a file outside the corpus may change, the guard judges the directory it
  runs in, a command line without a base is refused, and a list with an unusable line is reported
  with that line;
- by removing code without an observable effect: a second way to call git, a path filter behind
  which the release directories were compared again, and named encodings for a list of ASCII digests.

## equivalent (wording): 15

FMT-408 does not specify the help text of the command. Each mutant below changes only that.

| Mutant | Mutated |
|---|---|
| `x_main__mutmut_2` | `parser = argparse.ArgumentParser(description=None,` |
| `x_main__mutmut_4` | `parser = argparse.ArgumentParser(formatter_class=argparse.RawDescriptionHelpFormatter)` |
| `x_main__mutmut_5` | `)` |
| `x_main__mutmut_11` | `check = commands.add_parser('check', help=None)` |
| `x_main__mutmut_13` | `check = commands.add_parser('check', )` |
| `x_main__mutmut_16` | `check = commands.add_parser('check', help='XXrefuse a change of a frozen fileXX')` |
| `x_main__mutmut_17` | `check = commands.add_parser('check', help='REFUSE A CHANGE OF A FROZEN FILE')` |
| `x_main__mutmut_20` | `check.add_argument('--base-sha', required=True, help=None)` |
| `x_main__mutmut_23` | `check.add_argument('--base-sha', required=True, )` |
| `x_main__mutmut_27` | `check.add_argument('--base-sha', required=True, help='XXthe base commit of the pull requestXX')` |
| `x_main__mutmut_28` | `check.add_argument('--base-sha', required=True, help='THE BASE COMMIT OF THE PULL REQUEST')` |
| `x_main__mutmut_31` | `check.add_argument('--root', default='.', help=None)` |
| `x_main__mutmut_34` | `check.add_argument('--root', default='.', )` |
| `x_main__mutmut_38` | `check.add_argument('--root', default='.', help='XXthe repositoryXX')` |
| `x_main__mutmut_39` | `check.add_argument('--root', default='.', help='THE REPOSITORY')` |
