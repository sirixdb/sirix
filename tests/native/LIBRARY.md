# I3 libsirix build-artifact checks (NativeLibraryArtifact)

Written before the build for issue #1438. The requirements are
[NATIVE-502 to NATIVE-507](../../spec/NATIVE-embedded-c-api.md#25-shared-library-build-artifact);
this file says how each one is observed and what its oracle is. The artifact is an **ABI 0
preview**: it carries the header's 30 symbols, answers the two identity functions and refuses
every other call. These checks are evidence for the build artifact, not for any runtime
requirement of the chapter.

## What is built

`./gradlew :sirix-native:verifyNativeLibrary` (Linux x64, the pinned GraalVM, a C compiler, zlib
headers, `readelf`, `strace`, `timeout`, Python 3) builds and checks:

| Output under `bundles/sirix-native/build/libsirix/` | Content |
| --- | --- |
| `dist/libsirix.so.0` | the published binary: C facade over the core/query image |
| `dist/libsirix-manifest.json` | the package manifest (NATIVE-506) |
| `dist/include/sirix.h` | the public header, copied unchanged |
| `probe/libsirix_smoke.so` | the probe link: GraalVM's own link of the same image object |
| `link-commands.txt` | both link commands, as the link driver ran them |
| `verify/` | client and probe output and their exec/open traces |

native-image compiles the image once. Its final link then runs twice through
[`link-driver.sh`](../../bundles/sirix-native/src/main/sh/link-driver.sh): once exactly as
GraalVM issued it, with only the output replaced (the probe link), and once with the export list
generated from [`symbols.txt`](symbols.txt), the facade object and the SONAME (the published
binary). The probe link keeps GraalVM's isolate functions and the I2 probe entry points callable,
so the unchanged [`smoke.c`](smoke.c) can run the engine that the published binary contains but
does not yet expose.

The preview facade calls nothing in the image, and GraalVM's link collects unreferenced sections.
A link that only swapped the export list would therefore publish the facade alone: 14 KiB with
the right 30 symbols and no engine. The driver names every symbol of GraalVM's export list as a
required link root of the published binary (`--require-defined`), so the image is linked in but
not exported, and the check compares the two binaries' sections.

The builder runs with two threads and a 4 GiB heap. `GRAALVM_HOME` selects the toolchain;
without it the JVM running Gradle, then `JAVA_HOME`, is used if it has `native-image`.

## Requirement to observable check

| Requirement | Observation and independent oracle |
| --- | --- |
| NATIVE-502 | Every entry of the recorded image classpath is opened: the `path` of each record of `dependencies.json`, which is the one recorded form of the classpath. No entry belongs to the REST, CLI, Kotlin API, MCP, benchmark or example module; no entry registers an SLF4J provider other than the no-op one; the `META-INF/native-image/<group>/<artifact>` directories found (a shallower directory by its own name, files in `META-INF/native-image` itself as `.:<artifact>`) equal [`native-image-metadata.txt`](../../bundles/sirix-native/native-image-metadata.txt). Gradle's `verifyNativeLibraryIsolation` (part of `check`) reads the dependency graph: the image holds the projects native, query and core only, and no project declares a dependency on `:sirix-native`. |
| NATIVE-503 | `toolchain_pin` reads every `graalvm/setup-graalvm` step of `.github/workflows`; they must name one literal version. The builder version GraalVM wrote into its build output must contain that version as a whole token. The CPU target in the build output must be `x86-64-v3`, and the module's `native-image.properties` must declare exactly that `-march` and the one added feature `CLMUL`; the library itself must name SSE4.2 and CLMUL among the features it requires ([`cpu_features.py`](cpu_features.py)). Each classpath artifact is hashed again and compared with its manifest record; a `-SNAPSHOT` version must be marked. |
| NATIVE-504 | `readelf --dyn-syms`: every row of the symbol table is read — the size column is decimal up to 99,999 and hexadecimal above it, and only the table's header lines and the unnamed entry 0 are passed over, so a row the parser cannot read ends the run as could-not-run instead of dropping a symbol. The defined dynamic symbols equal `symbols.txt`, each `FUNC/GLOBAL/DEFAULT`. SONAME `libsirix.so.0`; the loaded binary reports ABI `0x00000001` and capability mask 0, read by Python (`ctypes`, in a child process) and by the C client. [`library_client.c`](library_client.c) calls every function with canary outputs, canary destination, chunk and error records, and input pointers into an unreadable page: status `SIRIX_UNSUPPORTED`, outputs zero, nothing else written, no input read, null outputs tolerated. |
| NATIVE-505 | The bytes of the binary and of the manifest are searched for the repository root, the user's home, the Gradle user home and the GraalVM home, each as given and in its resolved form, as UTF-8 and as UTF-16-LE text, in the file's own bytes and in every gzip member it embeds (the software bill of materials is one), and every distinct occurrence is reported; a location is no match where the next character continues a longer name (`/srv/build` against `/srv/builder`). The build's temporary and output directories lie below the repository root. `readelf -d`/`-l`: `DT_NEEDED` equals [`needed-libraries.txt`](../../bundles/sirix-native/needed-libraries.txt), no JDK library, no `DT_RPATH`/`DT_RUNPATH`, no text relocation, no executable stack. |
| NATIVE-506 | The manifest's sections and fields are exactly schema 1. Every value of its `artifact` section is recomputed from the file and compared, including the type. Build time, builder peak RSS and image sizes come from GraalVM's build output and must be positive. With `GITHUB_STEP_SUMMARY` set, a passing check appends the size, dependencies, build time and builder memory to the job summary. |
| NATIVE-507 | The C client runs twice with an empty environment and `PATH=/nonexistent`, under `strace -f -e trace=execve,execveat,open,openat`: once resolving all symbols with `dlopen(RTLD_NOW)`/`dlsym` (and requiring that Graal, JNI and probe names do not resolve), once linked against the binary. One thread, no `libjvm` mapping or open, exactly one `execve`. `smoke.c` then runs against the probe link the same way: `core_answer=42`, `query_answer=42`, the 16 cache shapes, `libjvm_loaded=0`, `snapshot_shutdown=0`, `teardown_result=0`, exit 0. The two recorded link commands must differ only in export list and output, plus the appended link roots, facade object and SONAME; the roots must equal the probe link's exported symbols, and no code, read-only data, data or image-heap section of the published binary may be smaller than the probe link's (`readelf -S`: the allocated `PROGBITS` and `NOBITS` sections, less the PLT, GOT, unwind index and init/fini stubs). The dynamic symbol, string, hash, version and relocation tables are no such sections, so the probe link may export any number of symbols of any length under any version node. |

Exit status of `check_library.py verify`: 0 all checks passed, 1 a requirement is violated (each
violation is printed as `FAIL NATIVE-…`), 2 the check could not run (a tool that is missing or
cannot do its work, such as an `strace` the host does not let trace, an input that cannot be read
or is malformed, a bad command line, a host location with fewer than two path components, which is
too short to search for, or an unexpected internal error). Every could-not-run reason names the
input or tool it is about, and is one line, or one line followed by the failing tool's own
diagnostics (a compiler's, `readelf`'s or `strace`'s, as that tool wrote them). A check that cannot
run is never reported as a pass or as a violation, and no input ends the run in a traceback. The
closing `PASS: NativeLibraryArtifact` is printed only when every requirement's check ran:
`--probe-directory` and `--link-log` are required, so the NATIVE-507 comparisons and engine flows
cannot be skipped.
A manifest whose sections are missing, unknown or of the wrong JSON type is a NATIVE-506 violation,
not a could-not-run; the NATIVE-503 checks that read those sections are then skipped. Every other
input is judged before it is used: the dependencies file must be a nonempty list of entries with a
nonempty string path and, when present, string coordinates, or neither subcommand runs.

`check_library.py pin` has the same endings. It prints the one pin of the workflows, and with
`--github-output PATH` also appends the single line `version=<pin>` to that file, the `name=value`
step-output format of `$GITHUB_OUTPUT`. The workflow's pin step is that one command, so the ending
is the step's: a disagreement over the pin fails the step and leaves the file as it found it,
instead of passing an empty version to `setup-graalvm`.

## Scripted mutations

`python3 -m unittest discover -s tests/native -p test_check_library.py` needs a C compiler,
`readelf` and `strace`, and no GraalVM. It builds the repository's facade through the repository's
link driver over a stand-in image object, and requires the checker to accept that build and to
reject each scripted mutation for the stated reason:

- **Facade** (`sirix.c`, text mutations that must still apply or the fixture is refused as stale):
  stable ABI major, minor zero, a capability bit, `SIRIX_OK` or another error as the refusal,
  an output left or set nonzero, a null output dereferenced, one of two outputs zeroed, a write to
  the error record, the destination buffer or the chunk record, a read of an input buffer or an
  options record, a thread started on load, a program executed on load.
- **Export list and link**: an added and a dropped export, GraalVM's own export list published as
  the binary, a data symbol, a weak and a protected function under an inventory name, the stable
  SONAME, an extra dependency, a JDK library, both run-path forms, an executable stack, text
  relocations, a planted host path in the binary and in the manifest.
- **Link driver**: a link without a version script, with two, without an output or with two, an
  absent or empty GraalVM export list, each missing setting and input; the product and probe
  commands compared argument by argument, with a missing root, no roots and a foreign option; and
  the link the driver issued before it named roots, which publishes the facade alone.
- **Manifest, toolchain and inputs**: every stated value altered, sections and fields dropped or
  added, disagreeing or missing GraalVM pins, another builder version, a `native` or implicit CPU
  target, a changed, missing, extra, reordered or unmarked dependency record, each forbidden
  module, a logging backend, unreviewed and absent metadata directories.
- **Engine probe**: each missing or different line of the probe's output, failing exit statuses, a
  second program or `libjvm` in the trace, and a stand-in engine that answers 41, fails teardown
  or skips a cache shape, run through the real `smoke.c`.

No Java logic is added by I3, so PIT has nothing to mutate; the facade and the checks are covered
by these scripted mutations, as the chapter's test plan prescribes for C and header contracts.

## Scope

Linux x64 only. Not checked here, and still required before the artifact may be called ABI 1:
every runtime requirement (NATIVE-101 to NATIVE-407), the installable package of NATIVE-501
(checksums, licences, provenance, pkg-config/CMake metadata, examples), a declared oldest glibc,
and the macOS arm64 and Windows x64 targets. The existing CLI, REST and query native executables
and the I2 smoke are unchanged.
