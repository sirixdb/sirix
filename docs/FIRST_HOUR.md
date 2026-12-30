# A stranger's first hour

Somebody finds the repository and wants a Java program of their own that stores a document, changes
it, shows what changed and asks what was known on an earlier day. This page records how far they got,
what was changed, and what the maintainer has to decide.

## How it was measured

An empty directory, a JDK 25, Maven 3.9 and the public README. Two versions: 1.0.0-beta7 from Maven
Central, and a build of `main` at `1162284`. Linux x64, four processors. The Docker demo was not
repeated, because the machine has no Docker. Times are the wall-clock time of the commands. The time a
person needs to read and think is not in them; it is why the list names every guess.

## Before

| # | Step | What happened | Time |
|---|---|---|---|
| 1 | README example, `JAVA_HOME` is an older JDK | `release version 25 not supported`. The text names JDK 25, the message does not say which variable to set. | 10 s |
| 2 | The same with `JAVA_HOME` on JDK 25 and the six options of the README | Works. About 36 lines of logging set-up surround three lines of output. | 7 s |
| 3 | Own program: which options? | The README gives six in one place and eight in another, the operations guide twelve. The lists differ. Guessed. | |
| 4 | Own program without options | Eight lines of JVM warnings, then `NoClassDefFoundError: jdk/incubator/vector/Vector` in a page class. By then the database directory exists. | 1 s |
| 5 | Which option is missing? | The message does not say. Found by trying: `--add-modules=jdk.incubator.vector` alone is enough, for beta7 and for `main`. | |
| 6 | Store JSON from Java | The README shows no call. Found in [AGENT_QUICKSTART.md](AGENT_QUICKSTART.md) and in the sources. | |
| 7 | Queries: add `sirix-query` | 13 compile errors, because the POM hides `sirix-core`. Guessed that it has to be added by hand. | 4 s |
| 8 | Difference of two revisions | `jn:diff`, found in the function list. Works. | |
| 9 | History of one field | `jn:all-times` on the field: `ClassCastException` in beta7. On `main` it works. Asking for the history of the whole document works in both. | |
| 10 | Both dates | `jn:open-bitemporal`. The resource needs the names of its two date fields when it is created. The option exists in Java for both versions, and in `jn:store` on `main` only. | |
| 11 | "Here is the new version, what changed?" | beta7 has no `jn:import`. On `main` it works, but a field whose value changes completely appears as one deletion and one insertion, and its history ends. | |
| 12 | `main` in an own project | `publishToMavenLocal` stops at the signing step: no GPG key. | 60 s |

**Where a stranger gave up:** at step 4 or 5. The Docker demo runs, the README's example runs, and the
first program of their own ends with an error inside SirixDB that names no option.

## After

The same machine, a new empty directory, a clone of this branch from GitHub. Dependencies were in the
local Maven repository in both measurements. "Beta7" is the project unchanged; "build" is the same
project against jars of this branch.

| # | Step | What happens now | Time |
|---|---|---|---|
| 1 | Find the way in the README | "Your first program" is in the links at the top, at the end of the Docker demo and in the embedded section. | |
| 2 | Clone and copy the folder | | 7 s |
| 3 | `mvn -q compile exec:exec`, beta7 | Order stored, changed twice, difference, history of the price, both dates. Nothing to guess. | 5 s |
| 4 | The same with the wrapper: `./gradlew -q run` | The same output. A first start also downloads Gradle: 22 s. | 12 s |
| 5 | XML: `-Dexample=LawHistory` | One changed sentence, and what the law said before. | 4 s |
| 6 | An older JDK in `JAVA_HOME` | Maven: "SirixDB needs JDK 25. Install it and set JAVA_HOME to its folder." Gradle finds an installed JDK 25 by itself. | 2 s |
| 7 | Own program, build, `sirix-query` as the only dependency | Compiles. | 3 s |
| 8 | Own program, build, no option | One exception from the first call. It names the option and the line for `java`, Gradle and Maven. No directory is left. | 3 s |
| 9 | "Here is the new version, what changed?", build | One call, one line of JSON. | 3 s |
| 10 | XML difference and both dates: `-Dexample=LawInForce`, build | Works. | 3 s |
| 11 | `main` in an own project | `publishToMavenLocal` works without a key. | 15 s |

**Where a stranger still loses time.** Until the next release, three things of the first list stay true for
beta7: no message names a missing option, `sirix-core` has to be added by hand, and `JsonNewVersion` and
the XML dates do not exist. The project hides the first two. The functions for XML had the prefix `xml:`
in beta7 and have `xn:` now; a program that runs `xml:diff` on beta7 also does not end, because a thread
stays alive. On this branch it ends. Four lines of JVM warnings remain, two reasons for them are in the
decisions below. An object in an array that changes by more
than half loses its history on import.

## Start options

The operations guide listed twelve. This is what was found for each. "Nothing" means three checks
agree: no class file of the libraries names the package, no source or dependency opens it by
reflection, and the programs of `FewestOptionsTest` run without it.

| Option | Needed by | Path | Without it | Now |
|---|---|---|---|---|
| `--add-modules=jdk.incubator.vector` | Vector API kernels in page, index and scan classes | open, write, commit, query, REST | error in a page class | **required**; the first call names it |
| `--enable-native-access=ALL-UNNAMED` | `mmap` and `madvise` for page memory | the first open or create of a process | one JVM warning; an error in a JVM that denies native access | **recommended**; in the manifest of the REST jar; named by the first call where it is denied |
| `--enable-preview` | nothing: no published class carries the preview mark | | no effect | removed |
| `--add-exports=java.base/jdk.internal.ref` | nothing | | no effect | removed |
| `--add-exports=java.base/sun.nio.ch` | nothing: `HashAlgorithm` stopped calling the buffer path of the checksum library | | no effect | removed |
| `--add-exports=jdk.unsupported/sun.misc` | nothing: the module exports the package to everyone anyway | | no effect | removed |
| `--add-exports=jdk.compiler/com.sun.tools.javac.file` | nothing: queries are not compiled ahead of time | | no effect | removed |
| `--add-opens=jdk.compiler/com.sun.tools.javac` | nothing, for the same reason | | no effect | removed |
| `--add-opens=java.base/java.lang` | nothing | | no effect | removed |
| `--add-opens=java.base/java.lang.reflect` | nothing | | no effect | removed |
| `--add-opens=java.base/java.io` | nothing | | no effect | removed |
| `--add-opens=java.base/java.util` | nothing | | no effect | removed |

The build passes the shorter list as well, to the compiler, the tests, the start scripts and the
container image, so a new need shows as a failure there. Three places keep the old options:

- the benchmark tasks and the scripts that start them, because their results are compared with results
  taken under those options;
- the native image builds, because no GraalVM was at hand to test a change;
- the tests of `sirix-query`, which keep `--enable-preview` for one test that uses a preview API.

Gradle itself opens some JDK packages to its test workers. `FewestOptionsTest` and
`MissingJvmOptionTest` start plain JVMs for that reason.

### What the check costs

The check runs where a database is created or opened, and when the global buffer manager is built. No
transaction, commit, page read or query passes through it. After the first call it reads one constant.

Bytes the calling thread allocated per operation, smallest of 41 runs after warm-up:

| Operation | `main` | with the check | caused by the check |
|---|---|---|---|
| first check of a process, class loading included | | 66,264, once | 66,264, once |
| create a database | 13,912 | 13,912 | 0 |
| open and close a database | 15,016 | 15,016 | 0 |
| begin and close a read transaction | 3,104 | 3,104 | 0, not on the path |
| change one number and commit | 234,520 | 232,208 | 0, not on the path; the figure varies between commits |

`RuntimeRequirementsAllocationBudgetTest` holds the repeated check at zero objects. Bytes per commit
and page reads cannot change: no code on those paths was touched.

## "Here is the new version. What changed?"

What existed on `main` for a caller who holds the complete new document:

| Way | JSON | XML |
|---|---|---|
| Java, `sirix-core` | No. `JsonFMSEImport` wrote only to a resource named `shredded` and swallowed errors. | No. `FMSEImport` is built the same way. |
| Query | Two calls: `jn:import`, then `jn:diff` with revision numbers that have to be asked for | Two calls: `xn:import`, then `xn:diff`, which returns an update script |
| REST | No route of its own. `PUT` on an existing resource starts a new history, so the old version is gone. The two queries work. | the same |
| Shell | the two queries | the two queries |
| MCP server | No tool. `sirix_query` runs the two queries. | no: the server is for JSON |

For JSON the smallest addition is one static method, `JsonNewVersion.store(session, document)`
([JAPI-118](../spec/JAPI-java-api.md#japi-118--a-new-version-in-one-call)). It is `jn:import` followed by
`BasicJsonDiff`; the function and the method share the import.

`jn:import` matched old and new nodes by similarity only, and it counted each plain field twice. One changed
price in a list of orders replaced the whole order, and its history ended there
([write-up](postmortems/import-counted-a-field-twice.md)). The count is right now. Fields have names, so
they are matched by name first
([JAPI-308](../spec/JAPI-java-api.md#japi-308--a-new-version-keeps-the-identity-of-its-fields)). Since then both
imports share one matching that looks at the content first
([JAPI-309](../spec/JAPI-java-api.md#japi-309--an-import-keeps-the-identity-of-what-did-not-change),
[write-up](postmortems/import-changes-identity.md)); the table below was measured before that.

Bytes the calling thread allocated for the comparison, the edits and the commit, smallest of 6 to 30
runs. Orders with three fields each; two fields changed in every tenth order:

| Document | `main` | Answer on `main` | here | Answer here |
|---|---|---|---|---|
| orders under names, 3 fields | 472,552 | 2 updates | 472,336 | 2 updates |
| orders under names, 300 fields | 4,803,000 | 20 updates | 4,801,168 | 20 updates |
| orders under names, 3,000 fields | 46,434,736 | 200 updates | 46,010,072 | 200 updates |
| orders in a list, 3 fields | 528,456 | 1 replaced order | 479,872 | 2 updates |
| orders in a list, 300 fields | 5,227,760 | 10 replaced orders | 4,517,976 | 20 updates |
| orders in a list, 3,000 fields | 216,451,944 | 100 replaced orders | 110,344,552 | 200 updates |

No read, no ordinary commit and no query other than `jn:import` runs this code.

**XML is described, not built.** `XmlNewVersion.store(session, document)` would be the same composition
around `FMSE`. What is missing is the answer: `sirix-core` has no difference format for XML, and the
update script is made in `sirix-query`. See the decisions.

## Decisions for the maintainer

Each row names what was done and the price of the alternative.

| Question | Done here | Alternative and its price |
|---|---|---|
| Can the vector option go too? | It stays required. | A scalar second version of every kernel, chosen at start-up. No option at all, but two implementations of each kernel to keep equal, and a program that is slow without saying so. |
| Start again with the option? | No. The error names the option. | A main class that starts a second JVM. Convenient for the shell, wrong for a library: the user's program owns the process. |
| Logging backend in the libraries | `sirix-core` still brings Logback and one `logback.xml`. A program with its own `logback.xml` still sees Logback's report about two files. | Bring `slf4j-api` only. A program then chooses its backend and has no conflict; without one, SLF4J prints one notice and errors of the engine are lost. Every packaged server and shell needs its own backend. |
| The `sun.misc.Unsafe` warning | It stays. It comes from `zero-allocation-hashing`, which computes the page checksums. | Another XXH3 library or an own one. The warning goes, and so does the risk that a later JDK removes the methods. The checksum is on the path of every page read and write, so the change needs a measurement on a quiet machine. |
| Signing | A local publication is unsigned, except in the release rehearsal, which asks for signatures. | Sign always. Nobody without a key can try `main` in another project. |
| Which node is a changed field? | A field of a kept object keeps its node if name and JSON type stay. | Similarity only, as on `main`. Shorter code, but the answer to "what changed" is a deletion and an insertion, and the history of the field ends. |
| Elements of an array | Matched by what they contain, then by the place between kept neighbours ([JAPI-309](../spec/JAPI-java-api.md#japi-309--an-import-keeps-the-identity-of-what-did-not-change)). | A key named by the caller, such as `id`. Orders in a list would keep their history whatever changes. It needs an option on the resource or the call, and rules for missing and repeated keys. |
| A stable method for a new version | `JsonNewVersion.store` is listed as expert: its name and its answer can still change. | List it as stable. A program could rely on it for all of 1.x, and a better name or a second argument would have to come beside it. |
| The difference of XML in Java | Not built. | (a) Move the update script to `sirix-core`: quick, but the caller gets a program, not data. (b) A format like the one of JSON, with paths for attributes and mixed text: useful to every client, and a new contract to specify and keep. Recommended: (b), after 1.0. |
| A REST route for a new version | Not built. | `PUT` with a parameter that keeps the history. One request for clients of any language; it needs its own rules for conditional writes. |
