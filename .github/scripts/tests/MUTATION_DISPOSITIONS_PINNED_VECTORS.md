# Mutation dispositions of the pinned-species check (mutmut)

Self-mutation record for [`pinned_vectors.py`](../pinned_vectors.py), kept by the rules of
[CONV-103](../../../spec/CONV-conventions.md#conv-103--specification-before-implementation) and
[CONV-201](../../../spec/CONV-conventions.md#conv-201--mutation-disposition-record): every surviving
mutant is answered by a behaviour test or listed below as equivalent with its reason.

Run: mutmut 3.8.1 against `pinned_vectors.py` (blob `128ee6eef9bb39a41cb5b03fd17aa9838b17e0b9`) and
`tests/test_pinned_vectors.py` (blob `b307a17a0d65c98ac4ddd5fe2db7b111bddac01e`), its 22 tests, inside a
user scope capped at `MemoryMax=3G`. Totals: **163 mutants, 146 killed, 2 timed out, 15 survived**.
Mutant names are mutmut's and are valid for those blobs only.

Reproduce: copy the script and `tests/` into a scratch project with
`[mutmut] source_paths = pinned_vectors.py` in `setup.cfg`, and place one main source that pins a
species behind `NativeVectors` below `bundles/core/src/main/java/`, both in the project and one level
above it (`RepositoryTest` reads the tree two levels above the script).

The first round left 19 survivors. Four asked about behaviour the suite did not state, and tests derived
from the requirements answer them: a comment inside a guard hides nothing (VEC-101), a name that holds
no species is not pinned (VEC-103), and a finding's line counts blank lines and the lines of a comment
(VEC-104).

| Mutant | Reason |
| --- | --- |
| `pinned_names__mutmut_16`, `_18` | Detected: the search for names no longer ends, and the time limit stops it. |
| `pinned_names__mutmut_17` (`names = found`) | Equivalent. Each round finds every name of the round before, because the pattern only gains names, so the union with the earlier set adds nothing. |
| `findings__mutmut_50` (search from offset 1) | Equivalent. It differs only for an arithmetic operator as the first character of a source, where no Java source has one: a comment is blanked before. |
| `findings__mutmut_54` (`count` from `None`) | Equivalent. `str.count` reads `None` as the start. |
| `main__mutmut_2` to `_5`, `_9`, `_13`, `_18`, `_19` | Equivalent. Only the wording of `--help` differs, which no requirement states. |
| `main__mutmut_33`, `_34` | Equivalent. Only the directory named in the message for a root without sources differs. The status 2 and the cause, which VEC-105 states, stay. |
| `main__mutmut_41` (`encoding=None`) | Equivalent where the check runs: Linux with a UTF-8 locale, where the default encoding is UTF-8. |
| `main__mutmut_43` (`'UTF-8'`) | Equivalent. Python treats both spellings as one codec. |
