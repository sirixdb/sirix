# Mutation dispositions of the vector width report (mutmut)

Self-mutation record for [`vector_width_report.py`](../../../bundles/sirix-benchmarks/vector_width_report.py),
kept by the rules of
[CONV-103](../../../spec/CONV-conventions.md#conv-103--specification-before-implementation) and
[CONV-201](../../../spec/CONV-conventions.md#conv-201--mutation-disposition-record): every surviving
mutant is answered by a behaviour test or listed below as equivalent with its reason.

Run: mutmut 3.8.1 against `vector_width_report.py` (blob `26981f5fd03c83fba9d8bb32895e5e9ccece639e`) and
`tests/test_vector_width_report.py` (blob `b8f550fac756b947a5495c8b069392c8cab04d50`), its 23 tests. Totals:
**263 mutants, 256 killed, 7 survived**. Mutant names are mutmut's and are valid for those blobs only.

Reproduce: copy the script and the test into a scratch project with
`[mutmut] source_paths = vector_width_report.py` in `setup.cfg`, the test below `tests/`, and point the
test's `SCRIPT` at the copy.

The first round left 23 survivors. Tests of what the module documentation states answer 16 of them: the
limits themselves count, a case the reference never ran has no verdict, the losses of several kernels add
up, bytes that round to none are left out, output that is not text is ignored, and the output is two
Markdown tables. The last one also found that the table had one cell too many when only one form was
measured.

| Mutant | Reason |
| --- | --- |
| `Measurements.__init____mutmut_3`, `Measurements.read__mutmut_2`, `_3` | Equivalent. The number of a file only keeps the rounds of different files apart, and every one of these numbers still differs from file to file. |
| `Measurements.forms__mutmut_10` | Equivalent. The message only gains two letters on each side; the refusal and its cause stay. |
| `main__mutmut_13`, `_16`, `_19` | Equivalent. Every line the report reads is ASCII, and a byte that is not is replaced in every encoding, so the default encoding and another spelling of UTF-8 read the same lines. |
