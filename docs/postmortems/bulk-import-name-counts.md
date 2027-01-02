# Bug: a bulk import counts one occurrence of a name for another name

- Fix / issue: [FMT-502](../../spec/FMT-disk-format.md#fmt-502--reference-counts-of-paths-and-names); case 12 of the [search for lost data](../../LOSS-SEARCH.md)
- Symptom: after a bulk import of a document with many different field names, the stored count of one name and of its
  path was one too low, and the count of the first name one too high. When all uses but one were removed later, the
  name went from the dictionary and the path from the path summary, and the remaining field had no name. Or the
  import ended with `path (…) was not pre-resolved for this build chunk` and stored nothing.
- Trigger: `ParallelBulkJsonImporter` with a top-level array and at least 512 different names. It is the name with
  the number 512, 1,024, 2,048 and so on. About half of all sets of names are not hit.
- Root cause: the scanner keeps the names in a hash table and gives each a place and an id. A new name was put in, the
  table grew and gave every name a new place, and the caller went on with the old place to find the id. An empty
  place reads as id 0, the first name.
- Why tests missed it: the comparison of the importer with the ordinary load used documents with a few names, and it
  compared the counts of paths but not those of names.
- Regression test: `BulkAssemblyEquivalenceOracleTest`, `parallelMatchesCursorForAnyNumberOfNames` around both
  numbers at which the table grows, in many chunks and in one, and `aNameOfAnImportStaysAsLongAsOneFieldHasIt`.
- Other tables that grow after an insertion were read for the same fault: all of them search the key again or do not
  use the old place.
- Cost: the id is read where the place was read before. An import of 2,000 records takes 227.2 million instructions
  before and after (callgrind, simple compiler, the smallest of six windows each).
- Lesson: see [`lessons.d`](../lessons.d/bulk-import-name-counts.md).
