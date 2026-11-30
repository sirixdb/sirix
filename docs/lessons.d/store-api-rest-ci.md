---
kind: note
---
When migrating an HTTP status contract, check each assertion's response ownership as well as its
expected status. A token response retained in the same test can make a later operation's assertion
pass without checking that operation at all. Exercise create, replace and delete through the actual
HTTP boundary, including authentication fixtures that create their own resource.

Mutation dispositions for coroutine return values must distinguish ignored private callback values
from a public generic writer result, and initial entry from resumed failure checks. Suspension and
cancellation are observable failure paths; an unconditional waiver of generated checks is unsound.

Collection timestamp reads should delegate VER-202 floor selection to the engine. Do not retain a
second nearest-revision correction after the engine contract has changed; bootstrap reader cleanup
still belongs to the collection's normal empty-document ownership path.

A dispatcher handoff that returns a newly acquired file is an ownership boundary: cancellation
can discard its result before the caller enters a finally block. Acquire and release the file
in the same owning scope, and dispatch only the operations that need another context. Hidden
database-owned sessions must be closed explicitly when they are excluded from the user pool.

Retire a derived maintainer before closing either session in its source/companion pair; a paused
maintainer can still own a live writer. An absent directory does not prove its path caches are
empty: process-wide revision-offset caches can survive a database instance.

Test hidden companions through an owned derived reader or the engine factory; keep user-level
resource-name refusals in force when constructing recovery fixtures.

Lesson fragments containing prose need `kind: note` front matter even when their Markdown renders
correctly on its own. Run the fragment check after adding or extending release documentation.
