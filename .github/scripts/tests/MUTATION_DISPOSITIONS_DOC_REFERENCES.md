# Mutation dispositions of the document reference check (mutmut)

Self-mutation record for [`doc_references.py`](../doc_references.py) (CONV-106 and CONV-107), kept
by the rules of the Java lane
([CONV-103](../../../spec/CONV-conventions.md#conv-103--specification-before-implementation),
[CONV-201](../../../spec/CONV-conventions.md#conv-201--mutation-disposition-record)): every surviving
mutant is killed by a behaviour test, removed with code that had no observable effect, or listed
below with its reason. No test was written to kill a mutant; each survivor was read as a question
about unasserted behaviour.

Run: mutmut 3.8.1 against `doc_references.py` (blob `c133c49909c121ba6e217589190b473b561ec8eb`),
two children, address space of each process limited to 4 GB. Totals: **604 mutants, 565 killed, 4
timeouts, 35 survived**, 0 without a covering test. Four of the 35 were then killed by tests derived
from the requirements, and each was run again on that blob with `test_doc_references.py` (blob
`efc7335abc49d12c0b6e59e4d0b4f1df7ecf1535`): the three that forget that an initializer has
begun (`statements` 21 to 23) and the one that shifts the line of a dead link behind code spans
(`dead_links` 15). An added test cannot revive a killed mutant. **31 remain, all listed.** Mutant names
are valid for that blob only.

Reproduce: copy the script and its test to `<scratch>/mm/w/` and `<scratch>/mm/w/tests/`, link
`<scratch>/mm/spec` to the repository's `spec`, take `WorkflowTest` out of the copy (it reads this
repository, not the mutated one), let the property test there use a fixed seed and no health check
(mutmut runs a test twice in one process), and run `mutmut run --max-children 2` with
`source_paths = ["doc_references.py"]`.

## First round

The first run left 65 of 618 alive. The answers, from CONV-106 and CONV-107:

- **Tests added:** members of a compact enum body, of an enum without a closing semicolon and of a
  second declarator behind an array initializer; a record component with an annotated parameter
  list; types that a nested class only extends or implements; an overload cited of a member that
  does not exist; `long ...` with a space; two aliases in one document; a bare number behind an alias
  and behind a directory alias; a citation behind text that is none; both files named in the message
  of an ambiguous path; a file name on either side of a bare number and a link; the line of a fault
  behind code spans.
- **Code removed:** the special case of an empty parameter list, the normalization of white space in a
  cited span, a second pass for `[]` behind a type, and the padding for a commit link.

## Survivors

| Mutant | Reason |
| --- | --- |
| `x_parameter_type__mutmut_16` | The text for an empty parameter. The declared and the cited list go through the same function, so any text that no type can be serves. |
| `JavaMembers.read_body__mutmut_14` | Replaces an annotation of a record component by text without white space before the type; only the last name counts. |
| `JavaMembers.statements__mutmut_2`, `JavaMembers.read_statement__mutmut_36` | `None` for `False`, only tested for truth. |
| `JavaMembers.statements__mutmut_4` | Also looks at the closing brace of the body, which starts and ends no declaration. |
| `JavaMembers.statements__mutmut_15`, `_28`, `JavaMembers.read_statement__mutmut_41` | Skip the first character of the next declaration. A name is read from the end of a declaration and follows at least a type, so its first character is never part of the name; a constructor has the name of its type, which is known. |
| `JavaMembers.read_statement__mutmut_52` | The last instead of the first opening parenthesis before a `=`. The contents of brackets and annotations are blanked, so there is one. |
| `x_prose__mutmut_3`, `_7` | Text without a citation in the lines of a fenced block, or one more empty line at the end. |
| `x_line_references__mutmut_6` | Text without a citation in place of a commit link, on the same line. |
| `x_line_references__mutmut_22` | A pattern that matches only a span holding `XX` twice before the number, in place of one that matches nothing. |
| `x_main__mutmut_2`, `_4`, `_5`, `_16`, `_18`, `_21`, `_22`, `_26`, `_30`, `_33`, `_34` | Wording and layout of the help text. |
| `x_main__mutmut_9`, `_11`, `_12` | The name under which the parser stores the command; there is one command and nothing reads it. |
| `x_main__mutmut_24`, `_28` | The root as text instead of a `Path`; the reader of the repository takes both. |
| `x_main__mutmut_25`, `_29` | No default root. `WorkflowTest.test_the_documents_of_this_repository_pass` detects it and was not part of the run; checked by hand, the command stops with a `TypeError`. |
