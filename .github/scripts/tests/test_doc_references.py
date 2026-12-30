"""Behavioural contracts for the references of the documents: CONV-106 and CONV-107 in
spec/CONV-conventions.md. Every case runs the command on a real Git repository."""
import contextlib
import gc
import importlib.util
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from workflow_semantics import commands
import yaml
from hypothesis import given, settings, strategies as st

REPOSITORY = Path(__file__).resolve().parents[3]
SCRIPT = Path(__file__).resolve().parents[1] / 'doc_references.py'
SPEC = importlib.util.spec_from_file_location('doc_references', SCRIPT)
doc_references = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(doc_references)

SOURCE = 'core/src/main/java/io/sirix/Trie.java'
JAVA = '''package io.sirix;

/** The trie. {@link Trie#documentedOnly} is only text. */
public final class Trie<K extends Comparable<K>> extends Base implements Walk {
  static final int MAX_HEIGHT = 64, MIN_HEIGHT = compute(1, 2);
  private final Map<String, List<int[]>> pages = new HashMap<>(4);
  private long[] keys;
  @Deprecated(since = "1", forRemoval = true)
  volatile int marked;
  final Runnable walk = () -> { int insideLambda = 1; insideLambda++; };

  static { int insideStatic = 3; }

  public Trie(final int height) { this.keys = new long[height]; }

  /* void commentedOut() {} */
  @Override
  public <T> T get(final K key, @Nullable final byte[] bytes) throws IOException {
    int insideMethod = 1;
    String text = "void quoted() {}";
    called(insideMethod);
    return null;
  }

  int get(Map<String, Integer> index, long... rest) { return 0; }

  abstract void open();

  enum Kind { LEAF, INNER(2) { int depth() { int insideConstant = 2; return 2; } }, LAST; int width() { return 1; } }

  enum Tiny {A,B}

  enum Plain { ONE(1), TWO(2) }

  static final int[] FIRST = {1}, SECOND = {2};

  static final Class<?> ANONYMOUS = new Object() {}.getClass();

  void trailing(int count, long ... rest) {}

  static class Cursor extends Cell implements Closeable {}

  record Entry(int slot, @Nullable List<String> names, @Size(max = 3) String label) { Entry { check(slot); } }

  @interface Marker { String value() default "x"; }

  interface Walk { void step(int by); }
}
'''


class Workspace:
    """A temporary Git repository that holds the given documents and sources."""

    def __init__(self, files):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        subprocess.run(['git', 'init', '--quiet', str(self.root)], check=True)
        for name, text in {SOURCE: JAVA, **files}.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            if isinstance(text, bytes):
                path.write_bytes(text)
            else:
                path.write_text(text, encoding='utf-8')

    def run(self, *arguments):
        # Finalize unreachable HTTPError objects from earlier tests before capturing, so a
        # Python 3.14 ResourceWarning for an unclosed 404 response cannot land in stderr.
        gc.collect()
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            try:
                code = doc_references.main([*(arguments or ('check',)), '--root', str(self.root)])
            except SystemExit as request:
                code = request.code
        return code, stdout.getvalue(), stderr.getvalue()


class DocumentTest(unittest.TestCase):
    def check(self, files):
        workspace = Workspace({'docs/a.md': files} if isinstance(files, str) else files)
        self.addCleanup(workspace.temporary.cleanup)
        return workspace.run()

    def accepted(self, files):
        code, output, errors = self.check(files)
        self.assertEqual((0, ''), (code, errors), output)
        return output

    def refused(self, files, *findings):
        """The check fails with exactly these findings, each a text its one line contains."""
        code, output, errors = self.check(files)
        self.assertEqual((1, ''), (code, errors), output)
        lines = output.splitlines()[:-1]
        self.assertEqual(len(findings), len(lines), output)
        for finding, line in zip(findings, lines):
            self.assertIn(finding, line)


# @Verifies("CONV-106")
class LineReferenceTest(DocumentTest):
    """Clauses 1 and 2: which documents are covered, and which line references they must not hold."""

    def test_every_form_that_names_a_file_and_a_line_is_refused(self):
        for citation in ('`Trie.java:12`', '`core/Trie.java:12-34`', '`Trie.java:~12`',
                         '`Trie.java:L12`', '(Trie.java:12)', 'Trie.java#L12', '`Trie.java#L12-L14`',
                         '`Trie.java` line 12', '`Trie.java` lines 12-34', '`Trie.java` (lines 12-34)',
                         '`Trie.java`, line 12', 'Trie.java line 12',
                         '`gate.py:7`', '`build.gradle:215`', '`Job.kt:3`', '`native.c:44`',
                         '[x](../core/src/main/java/io/sirix/Trie.java#L12)',
                         '[x](https://github.com/sirixdb/sirix/blob/main/core/Trie.java#L12)'):
            with self.subTest(citation=citation):
                self.refused(f'# A\n\nSee {citation}.\n', 'docs/a.md:3: line-reference: ')

    def test_a_number_that_continues_the_last_file_the_document_named_is_refused(self):
        self.refused('See `Trie.java#get`,\nand `:12-34`, `:99`.\n',
                     'docs/a.md:2: line-reference: :12-34', 'docs/a.md:2: line-reference: :99')
        self.refused('## `Trie.java`\n\n- one\n\n| a | `:12` |\n', 'docs/a.md:5: line-reference: :12')
        self.accepted('The server listens on `:9443`.\n\nSee `Trie.java#get`.\n')

    def test_a_number_that_continues_another_document_is_accepted(self):
        self.accepted('See `Trie.java#get` and `report.md:12`, `:99`.\n\nThen `:100`.\n')
        self.refused('See `report.md:12`, `Trie.java#get`, `:99`.\n', 'line-reference: :99')

    def test_a_header_of_the_reference_implementation_is_no_code_of_the_repository(self):
        self.accepted('`Trie.java#get` follows `HOTNode.hpp:12` and `:99`.\n')

    def test_a_link_to_a_section_does_not_change_the_file_a_number_continues(self):
        for link in ('[the rules](other.md#rules)', '[`other.md`](other.md#rules)', '[above](#a)'):
            with self.subTest(link=link):
                self.refused({'docs/a.md': f'# A\n`Trie.java` follows {link}, see `:12`.\n',
                              'docs/other.md': '# Rules\n'}, 'docs/a.md:2: line-reference: :12')
        self.refused({'docs/a.md': '[a long text](other.md#rules) names `Trie.java`: `:12`.\n',
                      'docs/other.md': '# Rules\n'}, 'line-reference: :12')
        self.accepted({'docs/a.md': '`other.md`, [a long text](other.md#rules), `:12`, `Trie.java`.\n',
                       'docs/other.md': '# Rules\n'})
        self.accepted({'docs/a.md': '`Trie.java`, and [other](other.md): `:12`.\n',
                       'docs/other.md': '# Rules\n'})

    def test_a_member_with_a_line_number_is_refused(self):
        self.refused('Fix `splitIndirect:228` and `Trie.get(K):12–14`.\n', 'splitIndirect:228',
                     'Trie.get(K):12–14')

    def test_an_alias_of_a_source_file_with_a_line_number_is_refused(self):
        table = f'| `TR` | `{SOURCE}` |\n| `t/` | `core/` |\n\n'
        self.refused(f'{table}See `TR:12-34`, `:99` and `Trie.java#get`.\n',
                     'docs/a.md:4: line-reference: TR:12-34', 'docs/a.md:4: line-reference: :99')
        self.accepted('The ratio `TR:12` in a document without that alias.\n')
        self.refused(f'| `TR` | `{SOURCE}` |\n| `WR` | `{SOURCE}` |\n\nSee `WR:12`.\n', 'WR:12')
        self.refused(f'| `TR` | `{SOURCE}` |\n\n`report.md` follows `TR#get`, `:99`.\n', ' :99')

    def test_an_alias_of_a_directory_is_no_source_file(self):
        self.accepted('| `t/` | `core/` |\n\nThe port `:9443`, and the ratio `t/:12`.\n')

    def test_a_reference_that_wraps_is_found_on_the_line_it_starts(self):
        self.refused('A\n`Trie.java`, lines\n12-34, and `Trie.get(K,\nV):12`.\n',
                     'docs/a.md:2: line-reference: ', 'docs/a.md:3: line-reference: ')

    def test_what_is_no_line_reference_is_accepted(self):
        for text in ('`localhost:8080`', '`Trie.java`: 12 pages', 'the first 12 lines of Trie.java',
                     '`sirix.cache:12`', 'at 12:30', '`HOST:80`', 'schema.json:12', '`n:12`'):
            with self.subTest(text=text):
                self.accepted(f'{text}\n')

    def test_a_link_to_a_full_commit_id_is_accepted(self):
        link = 'https://github.com/sirixdb/sirix/blob/{}/core/Trie.java#L12'
        self.accepted(f'[x]({link.format("0a4776bc1cb6c350660802a38043894143da1584")})\n')
        self.refused(f'[x]({link.format("0a4776bc")})\n', 'Trie.java#L12')

    def test_fenced_output_is_not_covered(self):
        self.accepted('```\nat io.sirix.Trie.get(Trie.java:12)\n```\n')

    def test_the_documents_are_the_root_docs_spec_and_the_fragments(self):
        cited = 'See `Trie.java:12`.\n'
        for path in ('README.md', 'docs/deep/er/a.md', 'spec/X-a.md', 'changelog.d/a.md'):
            with self.subTest(path=path):
                self.refused({path: cited}, f'{path}:1: line-reference: Trie.java:12')
        self.accepted({'bundles/x/evidence/a.md': cited, '.github/a.md': cited,
                       'spec/tools/tests/fixtures/a.md': cited, 'docs/a.txt': cited})

    def test_every_fault_is_named_and_counted(self):
        code, output, _ = self.check({'docs/a.md': '`A.java:1`\n', 'docs/b.md': '\n`B.java:2`\n'})
        self.assertEqual(1, code)
        self.assertEqual('2 documents, 2 faults', output.splitlines()[-1])
        self.assertIn('docs/b.md:2: ', output)
        self.assertEqual('1 document, 0 faults', self.accepted('text\n').strip())


# @Verifies("CONV-106")
class SymbolReferenceTest(DocumentTest):
    """Clauses 3 and 4: a cited symbol exists."""

    def test_the_file_and_the_member_exist(self):
        for citation in (f'{SOURCE}#get', 'io/sirix/Trie.java#MAX_HEIGHT', 'Trie.java#Entry'):
            with self.subTest(citation=citation):
                self.accepted(f'See `{citation}`.\n')

    def test_a_file_or_a_member_that_is_gone_is_refused(self):
        self.refused('Text.\nSee `Gone.java#get` and `Trie.java#gone`.\n',
                     'docs/a.md:2: unknown-file: Gone.java',
                     f'docs/a.md:2: unknown-symbol: Trie.java#gone is not declared in {SOURCE}')
        self.refused(f'See `other/{SOURCE}#get`.\n', 'unknown-file: ')
        self.refused('See `rie.java#get`.\n', 'unknown-file: rie.java')

    def test_a_path_that_fits_two_files_is_refused(self):
        files = {'other/io/sirix/Trie.java': JAVA}
        self.refused({**files, 'docs/a.md': '`Trie.java#get`\n'},
                     f'ambiguous-file: Trie.java may be {SOURCE} or other/io/sirix/Trie.java')
        self.accepted({**files, 'docs/a.md': f'`{SOURCE}#get`\n'})

    def test_the_repository_path_wins_over_a_longer_path_that_ends_with_it(self):
        self.accepted({'top/Trie.java': JAVA, 'deep/top/Trie.java': 'class Trie {}',
                       'docs/a.md': '`top/Trie.java#get`\n'})

    def test_an_alias_of_the_document_starts_a_path(self):
        table = '| Alias | Path |\n|---|---|\n| `t/` | `core/src/main/java/io/sirix/` |\n'
        self.accepted(f'{table}\nSee `t/Trie.java#get`.\n')
        self.accepted(f'See `t/Trie.java#get`.\n\n{table}')
        self.refused(f'{table}\nSee `t/Trie.java#gone`.\n', 'unknown-symbol: t/Trie.java#gone')
        self.refused({'docs/a.md': table, 'docs/b.md': '`t/Trie.java#get`\n'},
                     'docs/b.md:1: unknown-file: t/Trie.java')

    def test_an_alias_may_name_one_file(self):
        self.accepted(f'| `TR` | `{SOURCE}` |\n\nSee `TR#get`.\n')
        self.refused(f'| `TR` | `{SOURCE}` |\n\nSee `TR#gone`.\n', 'unknown-symbol: TR#gone')

    def test_a_bare_member_behind_a_member_of_something_else_is_not_looked_up(self):
        self.accepted('See `Trie.java#get`, then `Writer#own`, `#gone`.\n')
        self.refused('See `Writer#own`, `#one`, then `Trie.java#get`, `#gone`.\n',
                     'unknown-symbol: Trie.java#gone')

    def test_what_is_no_citation_hides_no_later_one(self):
        for text in ('`b.md#get`', '`File.java#member`', '`other`'):
            with self.subTest(text=text):
                self.refused(f'See {text} and `Trie.java#gone`.\n', 'unknown-symbol: Trie.java#gone')

    def test_a_bare_member_continues_the_last_named_file(self):
        self.accepted('See `Trie.java#get`, `#open`.\n\nLater `#MAX_HEIGHT`.\n')
        self.accepted('See `Trie.java`, class Javadoc, and `#open`.\n')
        self.refused('See `Trie.java#get`, `#gone`.\n', 'unknown-symbol: Trie.java#gone')
        self.accepted('A colour `#fff` in a document that names no file.\n')
        self.refused({'docs/a.md': 'See `Trie.java#get`, `Other.java#open`, `#get`.\n',
                      'o/Other.java': 'class Other { void open() {} }'}, 'Other.java#get')

    def test_a_code_span_that_wraps_hides_no_later_one(self):
        self.refused('The fields `a,\nb` (`Trie.java#pages`) and `#gone`, `Trie.java#lost`.\n',
                     'docs/a.md:2: unknown-symbol: Trie.java#gone', 'Trie.java#lost')
        self.accepted('See `Trie.java#get(K,\nbyte[])`.\n')

    def test_an_unpaired_backtick_ends_with_its_block(self):
        for end in ('\n\n', '\n- ', '\n| ', '\n## ', '\n1. ', '\n> '):
            with self.subTest(end=end):
                self.refused(f'One ` alone{end}`Trie.java#gone`\n', 'unknown-symbol: Trie.java#gone')

    def test_the_name_of_the_form_is_no_citation(self):
        self.accepted('Write `path/File.java#member` or `File.java#member`, then `#member`, '
                      'and never `File.java:line`.\n')

    def test_a_signature_picks_an_overload(self):
        for signature in ('(K, byte[])', '(Map, long...)', '(Map<String, Integer>, long[])'):
            with self.subTest(signature=signature):
                self.accepted(f'See `Trie.java#get{signature}`.\n')
        self.accepted('See `Trie.java#trailing(int, long...)`, `#trailing(int, long ...)`.\n')
        for signature in ('()', '(K)', '(byte[], K)', '(K, byte)', '(K,)'):
            with self.subTest(signature=signature):
                self.refused(f'See `Trie.java#get{signature}`.\n',
                             f'unknown-symbol: Trie.java#get{signature}')
        self.accepted('See `Trie.java#Trie(int)`, `#open()`.\n')
        self.refused('See `Trie.java#MAX_HEIGHT()`.\n', 'Trie.java#MAX_HEIGHT()')
        self.refused('See `Trie.java#gone(int)`.\n', 'unknown-symbol: Trie.java#gone(int)')

    def test_removed_code_is_named_without_the_form(self):
        self.accepted('`Gone.addEntry` in `Gone.java` was removed.\n')

    def test_a_link_to_a_heading_is_no_symbol(self):
        self.accepted({'docs/a.md': 'See [x](b.md#get) and `b.md#get`.\n', 'docs/b.md': '# Get\n'})

    def test_fenced_citations_are_not_checked(self):
        self.accepted('```\n`Gone.java#get`\n```\n')


# @Verifies("CONV-106")
class JavaMembersTest(DocumentTest):
    """Clause 3: what a Java file declares, and what it only mentions."""

    def test_every_kind_of_member_is_found(self):
        for name in ('Trie', 'MAX_HEIGHT', 'MIN_HEIGHT', 'pages', 'keys', 'marked', 'walk', 'get', 'open',
                     'Kind', 'LEAF', 'INNER', 'LAST', 'width', 'depth', 'Entry', 'slot', 'names', 'label',
                     'A', 'B', 'ONE', 'TWO', 'FIRST', 'SECOND', 'ANONYMOUS', 'trailing', 'Cursor', 'Marker',
                     'value', 'Walk', 'step'):
            with self.subTest(name=name):
                self.accepted(f'`Trie.java#{name}`\n')

    def test_what_a_file_only_mentions_is_no_member(self):
        for name in ('documentedOnly', 'commentedOut', 'quoted', 'called', 'insideMethod', 'insideLambda',
                     'insideStatic', 'insideConstant', 'key', 'compute', 'HashMap', 'String', 'Base', 'Override', 'since',
                     'check', 'by', 'IOException', 'T', 'int', 'final',
                     'static', 'getClass', 'Object', 'Cell', 'Closeable', 'Size', 'max'):
            with self.subTest(name=name):
                self.refused(f'`Trie.java#{name}`\n', f'unknown-symbol: Trie.java#{name}')


NAMES = st.from_regex(r'[a-z][a-z0-9]{0,6}[A-Z][a-z]{1,4}', fullmatch=True)
NOISE = st.sampled_from(('', '// void {0}() {{}}\n', '/* int {0}; */ ', '/** {{@link #{0}}} */\n'))
SHAPES = st.sampled_from((
    'int {0} = {1}(2);', 'private final Map<String, {1}[]> {0};', 'void {0}() {{ int {1} = 1; }}',
    'static <T> List<T> {0}(final int {1}) {{ if ({1} > 0) {{ {1}(); }} return null; }}',
    'class {0} {{ }}', 'enum {0} {{ ; }}', '@A({{"{1}", ")"}}) String {0} = "{{ {1}() ;";',
    "char {0} = '\"', other{0} = '{{';", 'abstract void {0}(int... {1});'))


# @Verifies("CONV-106")
class MemberPropertyTest(unittest.TestCase):
    """The members of a generated class are the names its declarations were generated from."""

    @settings(max_examples=200, deadline=None)
    @given(st.dictionaries(NAMES, st.tuples(SHAPES, NAMES, NOISE, NAMES), max_size=8))
    def test_the_members_are_exactly_the_declared_names(self, model):
        body = ''.join(noise.format(hidden) + shape.format(name, mentioned) + '\n'
                       for name, (shape, mentioned, noise, hidden) in model.items())
        declared = set(model) | {f'other{name}' for name, entry in model.items()
                                 if 'other' in entry[0]}
        members = doc_references.JavaMembers('Generated.java', f'class Generated {{\n{body}}}\n')
        self.assertEqual(declared | {'Generated'}, set(members.names))


# @Verifies("CONV-107")
class LinkTest(DocumentTest):
    def test_a_link_names_an_existing_file_directory_and_heading(self):
        self.accepted({'docs/a.md': '# Top\n[1](b.md) [2](deep) [3](b.md#one--two) [4](#top) '
                                    '[5](b.md#old-name) [6](https://sirix.io/x#y) [7](../README.md)\n',
                       'docs/b.md': '<a id="old-name"></a>\n## One: & two\n', 'docs/deep/c.md': '',
                       'README.md': ''})

    def test_a_dead_link_is_refused(self):
        self.refused({'docs/a.md': '[1](gone.md)\n[2](b.md#gone) [3](#gone)\n', 'docs/b.md': '# B\n'},
                     'docs/a.md:1: dead-link: gone.md', 'docs/a.md:2: dead-link: b.md#gone',
                     'docs/a.md:2: dead-link: #gone')

    def test_code_before_a_link_does_not_change_the_line_of_the_fault(self):
        self.refused('Some `code in a span`, `more` and\n[1](gone.md)\n[2](lost.md)\n',
                     'docs/a.md:2: dead-link: gone.md', 'docs/a.md:3: dead-link: lost.md')

    def test_links_in_code_are_not_links(self):
        self.accepted('`[1](gone.md)`\n\n```\n[1](gone.md)\n```\n')

    def test_a_fragment_file_is_read_as_part_of_the_document_it_is_collected_into(self):
        files = {'CHANGELOG.md': '# Changes\n', 'docs/LESSONS.md': '# Lessons\n', 'docs/b.md': ''}
        self.accepted({**files, 'changelog.d/x.md': '[1](docs/b.md) [2](#changes)\n',
                       'docs/lessons.d/x.md': '<a id="new"></a>\n[1](b.md) [2](#lessons) [3](#new)\n',
                       'docs/c.md': '[1](LESSONS.md#new)\n'})
        self.refused({**files, 'changelog.d/x.md': '[1](../docs/b.md)\n'}, 'dead-link: ../docs/b.md')
        self.refused({**files, 'docs/lessons.d/x.md': '[1](../b.md)\n'}, 'dead-link: ../b.md')

    def test_the_readme_of_a_fragment_directory_is_a_document_of_its_own(self):
        self.accepted({'CHANGELOG.md': '', 'changelog.d/README.md': '[1](../docs/b.md)\n', 'docs/b.md': ''})


# @Verifies("CONV-106")
class FailClosedTest(DocumentTest):
    """Clause 5: what cannot be read is no pass."""

    def test_an_unreadable_document_or_source_is_named_with_exit_two(self):
        code, output, errors = self.check({'docs/a.md': b'\xff\xfe\n'})
        self.assertEqual((2, ''), (code, output))
        self.assertIn('docs/a.md', errors)
        code, _, errors = self.check({'x/Bad.java': b'\xff', 'docs/a.md': '`Bad.java#x`\n'})
        self.assertEqual(2, code)
        self.assertIn('x/Bad.java', errors)

    def test_a_directory_that_is_no_repository_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            finished = subprocess.run([sys.executable, str(SCRIPT), 'check', '--root', directory],
                                      capture_output=True, text=True)
        self.assertEqual(2, finished.returncode)
        self.assertEqual('', finished.stdout)
        self.assertNotIn('Traceback', finished.stderr)

    def test_a_command_is_required(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as request:
            doc_references.main([])
        self.assertEqual(2, request.exception.code)


class WorkflowTest(unittest.TestCase):
    # @Verifies("CONV-106")
    # @Verifies("CONV-107")
    def test_the_check_blocks_on_every_pull_request_and_push(self):
        jobs = yaml.load((REPOSITORY / '.github/workflows/gradle.yml').read_text(encoding='utf-8'),
                         Loader=yaml.BaseLoader)['jobs']
        job, step = next((job, step) for job in jobs.values() for step in job['steps']
                         if ['python3', '.github/scripts/doc_references.py', 'check']
                         in list(commands(step.get('run', ''))))
        for part in (job, step):
            self.assertNotIn('if', part)
            self.assertNotIn('continue-on-error', part)
        self.assertEqual([['python3', '.github/scripts/doc_references.py', 'check']],
                         list(commands(step['run'])))

    # @Verifies("CONV-106")
    # @Verifies("CONV-107")
    def test_the_documents_of_this_repository_pass(self):
        finished = subprocess.run([sys.executable, str(SCRIPT), 'check'], capture_output=True, text=True)
        self.assertEqual((0, ''), (finished.returncode, finished.stderr), finished.stdout)


if __name__ == '__main__':
    unittest.main()
