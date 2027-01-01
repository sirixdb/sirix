"""CONV-205, comment-only sources: comment and white-space edits widen nothing (no JVM).

Derived from the requirement, not from the reporter: every observation is a manifest, a Gradle
command line, an exit status, `results.json` or `summary.md`, over real git histories.
"""
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / 'pr_mutation.py'
SPEC = importlib.util.spec_from_file_location('pr_mutation', SCRIPT)
mutation = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mutation)
sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_pr_mutation import class_bytes  # noqa: E402
from test_pr_mutation_dispositions import census_record, entry, lane, mutant, states  # noqa: E402

MAIN = 'src/main/java/'
CORE = 'bundles/sirix-core/'
TQ = '"""'

# Name -> (text at the merge base, text in the checked-out tree), as bytes where that matters.
# Only trivia differs in each pair, so the program's tokens are the same (JLS chapter 3).
COMMENT_ONLY = {
    'LineCommentEdited': ('class A { int x; // old\n}', 'class A { int x; // new text\n}'),
    'LineCommentAdded': ('class A { int x; }', '// header\nclass A { int x; }'),
    'LineCommentAtEndOfFile': ('class A { }', 'class A { } // no newline at the end'),
    'BlockCommentAdded': ('class A { int x; }', 'class A { /* why */ int x; }'),
    'BlockCommentBetweenOperands': ('class A { int x = 1+2; }', 'class A { int x = 1/**/+/***/2; }'),
    'CommentRemoved': ('class A { /* a\n b */ int x; }', 'class A { int x; }'),
    'JavadocRewritten': ('/** Old. */\nclass A { }', '/**\n * New {@link A}.\n */\nclass A { }'),
    'CommentedOutCode': ('class A { }', 'class A { // int y = 3;\n /* int z; */ }'),
    'CommentHoldingAQuote': ('class A { int x; }', 'class A { // it\'s "odd\n int x; }'),
    'CommentHoldingTheOtherOpener': ('class A { int x; }', 'class A { // /* open\n int x; /* // */ }'),
    'Reindented': ('class A {\nint x;\n}', 'class A {\n\t  int x;\n}'),
    'BlankLines': ('class A {\nint x;\n}', '\n\nclass A {\n\n\nint x;\n\n}\n\n'),
    'JoinedLines': ('class A\n{\nint x\n;\n}', 'class A { int x; }'),
    'SpacingAroundOperators': ('class A { int x=1+2*(3-4); }', 'class A { int x = 1 + 2 * ( 3 - 4 ); }'),
    'SpacingAfterAKeyword': ('class A { void f(){if(b){g();}} }', 'class A { void f() { if (b) { g(); } } }'),
    'TrailingWhiteSpace': ('class A { }\n', 'class A { }  \t \n'),
    'WindowsLineEndings': ('class A {\nint x;\n}\n', b'class A {\r\nint x;\r\n}\r\n'),
    'OldMacLineEndings': ('class A { // c\nint x;\n}\n', b'class A { // c\rint x;\r}\r'),
    'FormFeed': ('class A { int x; }', 'class A {\f int x; }'),
    'WindowsLineEndingsAroundATextBlock': (
        f'class A {{ String s = {TQ}\n  a\n  {TQ}; }}\n',
        f'class A {{ String s = {TQ}\r\n  a\r\n  {TQ}; }}\r\n'.encode()),
    'CommentAfterALiteralThatLooksLikeOne': (
        'class A { String s = "/* // */"; char c = \'"\'; }',
        'class A { String s = "/* // */"; char c = \'"\'; /* " */ }'),
    'CommentAfterEscapedQuotes': (
        'class A { String s = "\\\\"; String t = "\\""; char c = \'\\\'\'; }',
        'class A { String s = "\\\\"; /* a */ String t = "\\""; char c = \'\\\'\'; // b\n }'),
    'CommentAfterATextBlockHoldingQuotes': (
        f'class A {{ String s = {TQ}\n "" \\{TQ} // x\n {TQ}; }}',
        f'class A {{ String s = {TQ}\n "" \\{TQ} // x\n {TQ}; // y\n }}'),
    'CommentHoldingNonAsciiText': ('class A { }', 'class A { // größer 数据 \U0001f600\n }'),
    'UnicodeEscapeSpelling': ('class A { char c = \'\u00e4\'; }', 'class A { char c = \'\\u00e4\'; }'),
    'UnicodeEscapeWithRepeatedU': ('class A { char c = \'\\u00e4\'; }',
                                   'class A { char c = \'\\uuu00e4\'; }'),
    'UnicodeEscapeInAComment': ('class A { int x; }', 'class A { /* \\u0041 */ int x; }'),
}

# Each pair differs by at least one token, a token's text or a token boundary.
CODE = {
    'OneDigit': ('class A { int x = 1; }', 'class A { int x = 2; }'),
    'CodeAndComment': ('class A { int x = 1; // a\n}', 'class A { int x = 2; // b\n}'),
    'StatementRemoved': ('class A { void f() { g(); h(); } }', 'class A { void f() { g(); } }'),
    'StatementsReordered': ('class A { void f() { g(); h(); } }', 'class A { void f() { h(); g(); } }'),
    'StatementCommentedOut': ('class A { void f() { g(); } }', 'class A { void f() { // g();\n } }'),
    'StatementUncommented': ('class A { void f() { /* g(); */ } }', 'class A { void f() { g(); } }'),
    'CommentClosedEarlier': ('class A { /* a; int x; */ }', 'class A { /* a; */ int x; /**/ }'),
    'WhiteSpaceInAString': ('class A { String s = "a b"; }', 'class A { String s = "a  b"; }'),
    'WhiteSpaceInACharacter': ('class A { char c = \' \'; }', 'class A { char c = \'\t\'; }'),
    'CommentLookingTextInAString': (
        'class A { String s = "http://a"; }', 'class A { String s = "http://b"; }'),
    'BlockCommentLookingTextInAString': (
        'class A { String s = "/* a */"; }', 'class A { String s = "/* b */"; }'),
    'TextAfterAnEscapedQuote': (
        'class A { String s = "\\" // a"; }', 'class A { String s = "\\" // b"; }'),
    'IndentationInATextBlock': (
        f'class A {{ String s = {TQ}\n  a\n {TQ}; }}', f'class A {{ String s = {TQ}\n   a\n {TQ}; }}'),
    'BlankLineInATextBlock': (
        f'class A {{ String s = {TQ}\n a\n {TQ}; }}', f'class A {{ String s = {TQ}\n\n a\n {TQ}; }}'),
    'CommentLookingTextInATextBlock': (
        f'class A {{ String s = {TQ}\n // a\n {TQ}; }}', f'class A {{ String s = {TQ}\n // b\n {TQ}; }}'),
    'QuotedTextInATextBlock': (
        f'class A {{ String s = {TQ}\n "x" // a\n {TQ}; }}',
        f'class A {{ String s = {TQ}\n "x" // b\n {TQ}; }}'),
    'IncrementSplit': ('class A { int x = a + ++b; }', 'class A { int x = a ++ + b; }'),
    'UnaryPlusesJoined': ('class A { int x = a - - b; }', 'class A { int x = a -- b; }'),
    'ShiftSplit': ('class A { int x = a >> b; }', 'class A { int x = a > > b; }'),
    'WordsJoined': ('class A { int x; }', 'class A { intx; }'),
    'WordsJoinedAcrossAComment': ('class A { int/**/x; }', 'class A { intx; }'),
    'OperatorTurnedIntoAComment': ('class A { int x = a / b; }', 'class A { int x = a // b;\n ; }'),
    'NumberSplit': ('class A { double x = 1.5; }', 'class A { double x = 1 .5; }'),
    'ExponentSplit': ('class A { double x = 1e-5; }', 'class A { double x = 1e - 5; }'),
    'AnnotationAdded': ('class A { }', '@Deprecated class A { }'),
    'NonAsciiIdentifier': ('class A { int \u00e4; }', 'class A { int \u00f6; }'),
    'NonAsciiIdentifiersJoined': ('class A { \u00e4 \u00f6; }', 'class A { \u00e4\u00f6; }'),
    # JLS 3.3: escapes are translated before comments are recognised.
    'EscapedLineTerminatorEndsAComment': (
        'class A { // \\u0020 int x;\n }', 'class A { // \\u000a int x;\n }'),
    'EscapedCarriageReturnEndsAComment': (
        'class A { // \\u0020 int x;\n }', 'class A { // \\u000d int x;\n }'),
    'EscapedStarSlashEndsAComment': (
        'class A { /* x int y; */ }', 'class A { /* \\u002a\\u002f int y; /* */ }'),
    'RepeatedUInAnEscape': ('class A { // \\uuu0020 int x;\n }', 'class A { // \\uuu000a int x;\n }'),
    'EscapedBackslashIsNoEscape': (
        'class A { String s = "\\\\u0074"; }', 'class A { String s = "\\t"; }'),
    'EscapedBackslashRemoved': ('class A { String s = "a\\\\b"; }', 'class A { String s = "ab"; }'),
    'LeadingDotSplit': ('class A { double x = .5; }', 'class A { double x = . 5; }'),
}
# JLS 3.11 and 3.12: every separator and operator of more than one character is one token.
OPERATORS = ('...', '::', '->', '==', '>=', '<=', '!=', '&&', '||', '++', '--', '+=', '-=', '*=',
             '/=', '&=', '|=', '^=', '%=', '<<', '>>', '>>>', '<<=', '>>=', '>>>=')
CODE.update({f'Operator{number}SplitAt{at}': (f'class A {{ a {operator} b; }}',
                                              f'class A {{ a {operator[:at]} {operator[at:]} b; }}')
             for number, operator in enumerate(OPERATORS) for at in range(1, len(operator))})

# Token equality cannot be established, so the source is changed code.
UNDECIDED = {
    'UnterminatedBlockComment': ('class A { } /* a', 'class A { } /*  a'),
    'UnterminatedString': ('class A { String s = "a; }', 'class A { String s =  "a; }'),
    'UnterminatedCharacter': ("class A { char c = 'a; }", "class A { char c =  'a; }"),
    'StringAcrossLines': ('class A { String s = "a\n"; }', 'class A { String s =  "a\n"; }'),
    'CharacterAcrossLines': ("class A { char c = '\n'; }", "class A { char c =  '\n'; }"),
    'UnterminatedTextBlock': (f'class A {{ String s = {TQ}\n a }}', f'class A {{ String s =  {TQ}\n a }}'),
    # A closing-looking quote inside it does not end a text block.
    'UnterminatedTextBlockHoldingAQuote': (f'class A {{ String s = {TQ}\n "a" \n b }}',
                                           f'class A {{ String s = {TQ}\n "a" \n  b }}'),
    'UnterminatedTextBlockEndingInAString': (f'class A {{ String s = {TQ} a"\n b }}',
                                             f'class A {{ String s = {TQ} a"\n  b }}'),
    'BaseNotUtf8': (b'class A { } // \xe4', 'class A { } // a'),
    'HeadNotUtf8': ('class A { } // a', b'class A { } // \xe4'),
    'BothNotUtf8': (b'class A { } // \xe4', b'class A { } // \xf6'),
    'MalformedUnicodeEscape': ('class A { } // \\u00', 'class A { } // \\u0'),
    'MalformedUnicodeEscapeBeforeABackslashPair': (
        'class A { } // \\u00 \\\\', 'class A { } // \\u0 \\\\'),
}


def as_bytes(text):
    return text if isinstance(text, bytes) else text.encode()


class Repository:
    """A real history: a base commit, then the PR's edits, committed or left in the tree."""

    def __init__(self, root):
        self.root = root
        self.git('init', '-q', '-b', 'main')
        self.git('config', 'core.autocrlf', 'false')
        # Nothing but a commit makes a merge base, also when a test starts from no source.
        self.write({'README.md': 'base\n'})

    def git(self, *args):
        return subprocess.check_output(
            ['git', '-C', str(self.root), '-c', 'user.name=Test',
             '-c', 'user.email=test@example.invalid', *args], shell=False).decode().strip()

    def write(self, files):
        for path, text in files.items():
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(as_bytes(text))

    def commit(self, files):
        self.write(files)
        self.git('add', '-A', '--', '.')
        self.git('commit', '-q', '--allow-empty', '-m', 'change')
        return self.git('rev-parse', 'HEAD')

    def select(self, base):
        """What the real `select` command records for this checkout."""
        output = self.root.parent / 'selected'
        arguments = ['pr_mutation.py', 'select', '--root', str(self.root), '--base', base,
                     '--head', self.git('rev-parse', 'HEAD'), '--output', str(output)]
        with patch.object(sys, 'argv', arguments), contextlib.redirect_stdout(io.StringIO()):
            assert mutation.main() == 0
        return json.loads((output / 'selection.json').read_text())

    def run(self, base, **options):
        """`select`, then `run` with PIT replaced by one killed mutant per started module."""
        self.select(base)
        output = self.root.parent / 'selected'
        commands = {}
        self.interim = []  # what results.json and summary.md held as each later module started

        def execute(command, root, log, timeout):
            instrumentation = log.parent / 'report' / mutation.UNINSTRUMENTED_FILE
            instrumentation.parent.mkdir(parents=True, exist_ok=True)
            instrumentation.write_text('')
            if commands:
                self.interim.append((json.loads((output / 'results.json').read_text()),
                                     (output / 'summary.md').read_text()))
            module = command[1].strip(':').removesuffix(':pitest')
            targets = (output / module / 'targets.txt').read_text().split()
            tests = next(value.split('=', 1)[1].split(',') for value in command
                         if value.startswith('-PprMutationTests='))
            commands[module] = {'targets': targets, 'tests': tests}
            report = output / module / 'report/mutations.xml'
            report.parent.mkdir(parents=True, exist_ok=True)
            report.write_text('<mutations>' + mutant('KILLED', 1, klass=targets[0],
                                                     source=targets[0].rpartition('.')[2] + '.java')
                              + '</mutations>')
            # The restriction always writes its census; one mutant sat off the diff.
            (output / module / mutation.CENSUS_FILE).write_text(json.dumps(
                {'class': targets[0], 'method': 'm', 'descriptor': '()V', 'mutator': 'x.Y',
                 'indexes': [3], 'description': 'd', 'lineNumber': 999,
                 'sourceFile': targets[0].rpartition('.')[2] + '.java'}) + '\n')
            return 0
        with patch.object(mutation, 'execute', side_effect=execute):
            code = mutation.run(self.root, output, 300, blocking=True, **options)
        return (code, commands, json.loads((output / 'results.json').read_text()),
                (output / 'summary.md').read_text())


@contextlib.contextmanager
def history():
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp) / 'repo'
        root.mkdir()
        yield Repository(root)


class SourceClassificationTest(unittest.TestCase):
    """Which changed sources the manifest selects: one history holds every case of a table."""

    def selected(self, cases, suffix='.java', directory=MAIN + 'a/'):
        with history() as repository:
            prefix = CORE + directory
            base = repository.commit({f'{prefix}{name}{suffix}': pair[0]
                                      for name, pair in cases.items()})
            repository.commit({f'{prefix}{name}{suffix}': pair[1] for name, pair in cases.items()})
            manifest = repository.select(base)
        return {Path(source).stem for source in manifest['modules'].get('sirix-core', ())}, manifest

    def test_a_comment_or_white_space_edit_selects_nothing(self):
        selected, _ = self.selected(COMMENT_ONLY)
        for name in COMMENT_ONLY:
            with self.subTest(name=name):
                self.assertNotIn(name, selected)

    def test_every_token_edit_stays_selected(self):
        selected, _ = self.selected(CODE)
        for name in CODE:
            with self.subTest(name=name):
                self.assertIn(name, selected)

    def test_a_source_whose_tokens_cannot_be_compared_stays_selected(self):
        selected, _ = self.selected(UNDECIDED)
        for name in UNDECIDED:
            with self.subTest(name=name):
                self.assertIn(name, selected)

    def test_the_classification_does_not_depend_on_the_direction_of_the_edit(self):
        # Token equality is symmetric: reverting an edit is an edit of the same kind.
        reverse = {name: pair[::-1] for name, pair in {**COMMENT_ONLY, **CODE}.items()}
        selected, _ = self.selected(reverse)
        self.assertEqual(selected, set(CODE))

    def test_a_kotlin_comment_edit_stays_selected(self):
        # A line terminator can end a Kotlin statement, so CONV-205 leaves Kotlin alone.
        selected, _ = self.selected({'Tools': ('fun f() = 1 // a\n', 'fun f() = 1 // b\n')},
                                    '.kt', 'src/main/kotlin/a/')
        self.assertEqual(selected, {'Tools'})

    def test_a_module_with_only_comment_only_sources_leaves_the_selection(self):
        _, manifest = self.selected({'Foo': COMMENT_ONLY['LineCommentEdited']})
        self.assertEqual(manifest['modules'], {})

    def test_the_manifest_keeps_the_changed_lines_of_a_comment_only_source(self):
        _, manifest = self.selected({'Foo': ('class A {\nint x; // a\n}\n',
                                             '// one\nclass A {\nint x; // b\n}\n'),
                                     'Gone': ('class A {\n// a\n}\n', 'class A {\n}\n')})
        self.assertEqual(manifest['changed_lines'],
                         {'sirix-core': {MAIN + 'a/Foo.java': [1, 3], MAIN + 'a/Gone.java': []}})


class RevisionTest(unittest.TestCase):
    """The two texts are the merge base's and the checked-out tree's."""

    FOO, BAR = CORE + MAIN + 'a/Foo.java', CORE + MAIN + 'a/Bar.java'

    def test_an_added_source_is_changed_code_even_when_it_holds_only_a_comment(self):
        with history() as repository:
            base = repository.commit({})
            repository.commit({self.FOO: '// package a;\n'})
            self.assertEqual(repository.select(base)['modules'], {'sirix-core': [MAIN + 'a/Foo.java']})

    def test_a_renamed_source_is_changed_code(self):
        with history() as repository:
            base = repository.commit({self.FOO: 'package a;\nclass Foo { int x; int y; }\n'})
            repository.git('mv', '--', self.FOO, self.BAR)
            repository.commit({})
            self.assertEqual(repository.select(base)['modules'], {'sirix-core': [MAIN + 'a/Bar.java']})

    def test_a_symbolic_link_on_either_side_is_changed_code(self):
        text = 'package a;\nclass Foo { }\n'
        for linked_first in (True, False):
            with self.subTest(linked_first=linked_first), history() as repository:
                target = repository.root / self.FOO
                target.parent.mkdir(parents=True)

                def link():
                    target.unlink(missing_ok=True)
                    # The link's own text and the text it leads to are both that of the file.
                    (target.parent / 'Real.txt').write_text(text)
                    target.symlink_to('Real.txt')

                def regular():
                    target.unlink(missing_ok=True)
                    target.write_text('Real.txt' if linked_first else text)
                for step in ((link, regular) if linked_first else (regular, link)):
                    step()
                    head = repository.commit({})
                    if step is (link if linked_first else regular):
                        base = head
                self.assertEqual(repository.select(base)['modules'],
                                 {'sirix-core': [MAIN + 'a/Foo.java']})

    def test_a_source_that_was_a_link_does_not_hide_a_comment_only_source_beside_it(self):
        # Each source is judged on its own; Aaa.java comes first in every listing.
        link = CORE + MAIN + 'a/Aaa.java'
        with history() as repository:
            repository.write({self.FOO: 'class A { int x = 1; }\n'})
            (repository.root / link).symlink_to('Foo.java')
            base = repository.commit({})
            (repository.root / link).unlink()
            repository.commit({link: 'class A { int x = 1; }\n',
                               self.FOO: 'class A { int x = 1; } // note\n'})
            self.assertEqual(repository.select(base)['modules'], {'sirix-core': [MAIN + 'a/Aaa.java']})

    def test_an_uncommitted_code_edit_counts_because_the_tree_is_what_is_mutated(self):
        with history() as repository:
            base = repository.commit({self.FOO: 'class A { int x = 1; }\n'})
            repository.commit({self.FOO: 'class A { int x = 1; } // note\n'})
            self.assertEqual(repository.select(base)['modules'], {})
            repository.write({self.FOO: 'class A { int x = 2; } // note\n'})
            self.assertEqual(repository.select(base)['modules'], {'sirix-core': [MAIN + 'a/Foo.java']})

    def test_code_changed_only_on_the_base_branch_is_not_the_prs_change(self):
        with history() as repository:
            fork = repository.commit({self.FOO: 'class A { int x = 1; }\n'})
            base = repository.commit({self.FOO: 'class A { int x = 2; }\n'})
            repository.git('checkout', '-qb', 'pr', fork)
            repository.commit({self.FOO: '// note\nclass A { int x = 1; }\n'})
            self.assertEqual(repository.select(base)['modules'], {})

    def test_a_source_path_is_never_read_as_a_git_pattern_or_option(self):
        # `[ab]` as a pattern would match a.java's directory instead of its own.
        path = CORE + MAIN + '[ab]/Foo.java'
        with history() as repository:
            base = repository.commit({path: 'class A { int x = 1; }\n',
                                      CORE + MAIN + 'a/Foo.java': 'class A { int x = 2; }\n'})
            repository.commit({path: 'class A { int x = 2; }\n',
                               CORE + MAIN + 'a/Foo.java': 'class A { int x = 2; } // c\n'})
            self.assertEqual(repository.select(base)['modules'],
                             {'sirix-core': [MAIN + '[ab]/Foo.java']})


class PropertyTest(unittest.TestCase):
    """Invariants over generated token sequences; seeds are fixed, so a failure repeats."""

    TOKENS = ('class', 'x', 'y1', '_z$', '\u00e4', '0', '42L', '1.5e-3', '0x1F', '"a // b"', '"/*"',
              '"\\""', '"\\\\"', "'\"'", "'\\''", "'/'", TQ + '\n  a " b\n ' + TQ, '(', ')', '{', '}',
              ';', ',', '.', '@', '=', '+', '-', '*', '/', '%', '<', '!', '~', '?', ':', '&', '|',
              '^', '++', '--', '&&', '||', '==', '!=', '<=', '>=', '+=', '-=', '->', '::', '<<',
              '>>', '>>>', '...')
    TRIVIA = (' ', '\n', '\t', '\r\n', '\f', '/**/', '/* a "b */', '// it\'s\n', '/** {@code *} */',
              '// /* open\n', '/* // */', '   ')

    def rendered(self, generator, tokens):
        """The tokens, separated by random trivia: at least one item, so no two tokens join.

        White space comes first after a `/`, which would open a comment with the next one's slash.
        """
        text = ''
        for token in [*tokens, '']:
            separators = generator.choices(self.TRIVIA, k=generator.randint(1, 3))
            text += (' ' if text.endswith('/') else '') + ''.join(separators) + token
        return text

    def pairs(self, seed, count, change):
        generator = random.Random(seed)
        cases = {}
        for number in range(count):
            tokens = generator.choices(self.TOKENS, k=generator.randint(1, 25))
            cases[f'Case{number:03}'] = (self.rendered(generator, tokens),
                                         self.rendered(generator, change(generator, list(tokens))))
        return cases

    def assert_selected(self, cases, expected):
        selected, _ = SourceClassificationTest.selected(self, cases)
        wrong = selected ^ expected
        self.assertEqual(wrong, set(), {name: cases[name] for name in sorted(wrong)[:3]})

    def test_any_respacing_and_recommenting_of_the_same_tokens_selects_nothing(self):
        self.assert_selected(self.pairs(1205, 300, lambda generator, tokens: tokens), set())

    def test_any_single_token_edit_stays_selected(self):
        def edit(generator, tokens):
            position = generator.randrange(len(tokens))
            kind = generator.choice(('insert', 'delete', 'replace'))
            other = generator.choice([token for token in self.TOKENS if token != tokens[position]])
            if kind == 'insert':
                tokens.insert(position, other)
            elif kind == 'delete':
                del tokens[position]
            else:
                tokens[position] = other
            return tokens
        cases = self.pairs(2205, 300, edit)
        self.assert_selected(cases, set(cases))


class LaneScopeTest(unittest.TestCase):
    """The reported defect: 23 benchmark-package tests joined a query analysis over one comment."""

    CHANGED, BENCH = 'io/sirix/query/scan/Kernel.java', 'io/sirix/query/bench/ScaleBenchMain.java'
    QUERY = 'bundles/sirix-query/'

    def tree(self, repository):
        files = {f'{self.QUERY}src/main/java/{self.CHANGED}':
                 'package io.sirix.query.scan;\nclass Kernel { int x = 1; }\n',
                 f'{self.QUERY}src/main/java/{self.BENCH}':
                 'package io.sirix.query.bench;\nclass ScaleBenchMain { int x = 1; } // old\n',
                 f'{self.QUERY}src/test/java/io/sirix/query/scan/KernelTest.java':
                 'package io.sirix.query.scan;\nclass KernelTest {}\n'}
        for number in range(23):
            files[f'{self.QUERY}src/test/java/io/sirix/query/bench/Bench{number}Test.java'] = (
                f'package io.sirix.query.bench;\nclass Bench{number}Test {{}}\n')
        for name in (self.CHANGED, self.BENCH):
            compiled = repository.root / self.QUERY / 'build/classes/java/main' / name
            compiled.parent.mkdir(parents=True)
            compiled.with_suffix('.class').write_bytes(
                class_bytes(name.removesuffix('.java'), Path(name).name))
        repository.write({'.gitignore': 'build/\n'})
        return repository.commit(files)

    def analysed(self, edits, **options):
        with history() as repository:
            base = self.tree(repository)
            repository.commit({f'{self.QUERY}src/main/java/{name}': text
                               for name, text in edits.items()})
            return repository.run(base, **options)

    CODE_EDIT = {CHANGED: 'package io.sirix.query.scan; class Kernel { int x = 2; }\n'}
    COMMENT_EDIT = {BENCH: 'package io.sirix.query.bench;\n'
                           'class ScaleBenchMain { int x = 1; } // new\n// more\n'}

    def test_a_comment_only_source_leaves_the_other_sources_scope_unchanged(self):
        code, alone, _, _ = self.analysed(self.CODE_EDIT)
        self.assertEqual((code, alone), (0, {'sirix-query': {
            'targets': ['io.sirix.query.scan.Kernel'],
            'tests': ['io.sirix.query.scan.KernelTest*']}}))
        code, together, results, summary = self.analysed({**self.CODE_EDIT, **self.COMMENT_EDIT})
        self.assertEqual((code, together), (0, alone))
        self.assertEqual(results['modules'][0]['sources'], ['src/main/java/' + self.CHANGED])
        # Its two changed lines are listed apart from the one analysed line and its mutant.
        self.assertEqual(results['modules'][0]['changed_line_count'], 1)
        self.assertEqual(results['modules'][0]['changed']['total'], 1)
        self.assertEqual(results['comment_only'],
                         {'sirix-query': {'src/main/java/' + self.BENCH: 2}})
        self.assertIn(f'- sirix-query: src/main/java/{self.BENCH} (2 changed lines)',
                      summary.replace('\\', ''))

    def test_a_real_edit_beside_the_comment_edit_keeps_the_package_tests(self):
        code, commands, results, summary = self.analysed(
            {self.BENCH: 'package io.sirix.query.bench; class ScaleBenchMain { int x = 2; } // new\n'})
        self.assertEqual(commands['sirix-query']['targets'], ['io.sirix.query.bench.ScaleBenchMain'])
        self.assertEqual(len(commands['sirix-query']['tests']), 23)
        self.assertEqual((code, results['comment_only']), (0, {}))
        self.assertNotIn('omment-only', summary)

    def test_a_pr_of_comments_alone_starts_no_analysis_and_is_clean(self):
        code, commands, results, summary = self.analysed(self.COMMENT_EDIT)
        self.assertEqual((code, commands, results['modules']), (0, {}, []))
        self.assertIn('PIT skipped', summary)
        self.assertIn(self.BENCH, summary.replace('\\', ''))

    def test_each_job_of_a_split_lane_lists_its_own_comment_only_sources(self):
        for options, listed in (({'only': ['sirix-query']}, True), ({'skip': ['sirix-query']}, False)):
            with self.subTest(options=options):
                _, _, results, summary = self.analysed(self.COMMENT_EDIT, **options)
                self.assertEqual('sirix-query' in results['comment_only'], listed)
                self.assertEqual(self.BENCH in summary.replace('\\', ''), listed)

    def test_each_job_lists_exactly_its_own_modules(self):
        paths = {module: f'bundles/{module}/{MAIN}a/Foo.java' for module in ('sirix-core', 'sirix-query')}
        with history() as repository:
            base = repository.commit({path: 'class A { }\n' for path in paths.values()})
            repository.commit({path: 'class A { } // c\n' for path in paths.values()})
            for module in paths:
                with self.subTest(module=module):
                    _, _, results, _ = repository.run(base, only=[module])
                    self.assertEqual(results['comment_only'], {module: {MAIN + 'a/Foo.java': 1}})

    def test_the_results_of_a_run_killed_between_modules_already_list_them(self):
        # CI uploads whatever a killed job wrote, so the listing cannot wait for the last module.
        core = f'{CORE}{MAIN}a/Foo.java'
        compiled = 'bundles/sirix-core/build/classes/java/main/a/Foo.class'
        with history() as repository:
            repository.write({core: 'package a;\nclass Foo { int x = 1; }\n',
                              f'{CORE}src/test/java/a/FooTest.java': 'package a;\nclass FooTest {}\n',
                              compiled: class_bytes('a/Foo', 'Foo.java')})
            base = self.tree(repository)
            repository.commit({core: 'package a;\nclass Foo { int x = 2; }\n',
                               **{f'{self.QUERY}src/main/java/{name}': text for name, text
                                  in {**self.CODE_EDIT, **self.COMMENT_EDIT}.items()}})
            code, commands, _, _ = repository.run(base)
        self.assertEqual((code, len(commands), len(repository.interim)), (0, 2, 1))
        results, summary = repository.interim[0]
        self.assertEqual(results['comment_only'], {'sirix-query': {'src/main/java/' + self.BENCH: 2}})
        self.assertIn(self.BENCH, summary.replace('\\', ''))

    def test_a_list_at_the_limit_is_complete_and_claims_nothing_left_out(self):
        with history() as repository:
            paths = [f'{CORE}{MAIN}a/Foo{number:03}.java'
                     for number in range(mutation.SUMMARY_MUTANT_LIMIT)]
            base = repository.commit({path: 'class A { }\n' for path in paths})
            repository.commit({path: 'class A { } // c\n' for path in paths})
            _, _, _, summary = repository.run(base)
        for path in (paths[0], paths[-1]):
            self.assertIn(f'- sirix-core: {path.removeprefix(CORE)} (1 changed line)\n',
                          summary.replace('\\', ''))
        self.assertNotIn(' more; see', summary)

    def test_a_long_list_is_cut_in_the_summary_and_complete_in_the_results(self):
        with history() as repository:
            paths = [f'{CORE}{MAIN}a/Foo{number:03}.java' for number in range(103)]
            base = repository.commit({path: 'class A { }\n' for path in paths})
            repository.commit({path: 'class A { } // c\n' for path in paths})
            code, _, results, summary = repository.run(base)
        self.assertEqual(code, 0)
        self.assertEqual(results['comment_only'],
                         {'sirix-core': {path.removeprefix(CORE): 1 for path in paths}})
        listed = [path for path in paths if path.removeprefix(CORE) in summary.replace('\\', '')]
        self.assertEqual(listed, paths[:mutation.SUMMARY_MUTANT_LIMIT])
        self.assertIn('Comment-only sources: 103.', summary)
        self.assertIn(f'- and {103 - mutation.SUMMARY_MUTANT_LIMIT} more; see `results.json`.',
                      summary)

    def test_the_scheduled_report_still_mutates_a_comment_only_source(self):
        """CONV-206: the scheduled debt report mutates every source its window changed.

        Leaving comment-only sources out is the pull-request lane's rule alone (CONV-205), so the
        pre-existing debt of such a source stays visible in the one report that measures it.
        """
        commands = {}
        with history() as repository:
            base = self.tree(repository)
            repository.commit({f'{self.QUERY}src/main/java/{name}': text
                               for name, text in self.COMMENT_EDIT.items()})
            output = repository.root.parent / 'full'
            output.mkdir()

            def execute(command, root, log, timeout):
                instrumentation = log.parent / 'report' / mutation.UNINSTRUMENTED_FILE
                instrumentation.parent.mkdir(parents=True, exist_ok=True)
                instrumentation.write_text('')
                module = command[1].strip(':').removesuffix(':pitest')
                targets = (output / module / 'targets.txt').read_text().split()
                commands[module] = {'targets': targets, 'tests': next(
                    value.split('=', 1)[1].split(',') for value in command
                    if value.startswith('-PprMutationTests='))}
                report = output / module / 'report/mutations.xml'
                report.parent.mkdir(parents=True, exist_ok=True)
                report.write_text('<mutations>' + mutant(
                    'SURVIVED', 2, klass=targets[0],
                    source=targets[0].rpartition('.')[2] + '.java') + '</mutations>')
                return 0
            with patch.object(mutation, 'window_base', return_value=base), \
                 patch.object(mutation, 'execute', side_effect=execute):
                self.assertEqual(mutation.full_scope(repository.root, output, 30, 7), 0)
            selection = json.loads((output / 'selection.json').read_text())
            results = json.loads((output / 'results.json').read_text())
            summary = (output / 'summary.md').read_text()
        self.assertEqual(selection['modules'], {'sirix-query': ['src/main/java/' + self.BENCH]})
        self.assertEqual(commands['sirix-query']['targets'], ['io.sirix.query.bench.ScaleBenchMain'])
        self.assertEqual(len(commands['sirix-query']['tests']), 23)
        self.assertEqual(results['modules'][0]['sources'], ['src/main/java/' + self.BENCH])
        self.assertNotIn('comment_only', results)
        self.assertNotIn('omment-only', summary)


class DispositionTest(unittest.TestCase):
    """CONV-205 leaves CONV-202's rule 2 alone: a changed line of the method still counts."""

    SOURCE = 'src/main/java/a/Foo.java'

    def verdict(self, lines, head, base):
        with lane() as work:
            (work.root / mutation.DISPOSITIONS_FILE).write_text(head)
            (work.output / 'selection.json').write_text(json.dumps({
                'modules': {}, 'changed_lines': {'sirix-core': {self.SOURCE: lines}},
                'dispositions_base': base}))
            code = mutation.run(work.root, work.output, 10, blocking=True)
            results = json.loads((work.output / 'results.json').read_text())
            return code, states(results), [record['action']
                                           for record in results['dispositions']['entries']]

    def test_an_entry_of_a_method_on_a_changed_line_still_needs_re_confirmation(self):
        code, found, _ = self.verdict([11], entry(), entry())
        self.assertEqual((code, found), (1, ['needs re-confirmation']))
        code, found, _ = self.verdict([5], entry(), entry())
        self.assertEqual((code, found), (0, ['out of scope']))
        code, found, _ = self.verdict([11], entry(checked_at='d' * 40), entry())
        self.assertEqual((code, found), (0, ['not judged']))

    def test_a_class_this_run_did_not_mutate_is_never_told_its_mutant_is_gone(self):
        """CONV-202 rule 5: only a mutated class's complete generated set shows a mutant absent.

        A comment-only source leaves its classes out of `targetClasses`, so this run measured
        nothing about them; telling the author to remap or delete a reviewed entry would be wrong.
        """
        cases = (('equivalent', [11], entry(), entry(), 'needs re-confirmation'),
                 ('killed-out-of-lane', [11], entry('killed-out-of-lane'),
                  entry('killed-out-of-lane'), 'needs re-confirmation'),
                 ('unchanged method', [5], entry(), entry(), 'out of scope'),
                 ('re-confirmed', [11], entry(checked_at='d' * 40), entry(), 'not judged'))
        for name, lines, head, base, state in cases:
            with self.subTest(case=name):
                _, found, actions = self.verdict(lines, head, base)
                self.assertEqual(found, [state])
                self.assertNotIn(mutation.REMAP_HINT, actions[0])
                self.assertNotIn('delete it', actions[0])
                if state == 'needs re-confirmation':
                    self.assertTrue(actions[0].endswith('at least `checked_at`'), actions[0])

    def test_a_class_this_run_mutated_still_points_to_the_moved_mutant(self):
        # The same entry, same changed method, but its class was a target: absence is measured.
        with lane() as work:
            code, results, _ = work.run([mutant('SURVIVED', 10, indexes=(12,))], head=entry(),
                                        base=entry(), changed=(11,))
        self.assertEqual((code, states(results)), (1, ['needs re-confirmation']))
        self.assertIn(mutation.REMAP_HINT, results['dispositions']['entries'][0]['action'])

    def test_a_censused_mutant_of_a_changed_method_is_not_reported_as_gone(self):
        """CONV-202: a census identity proves the mutant exists, so the entry only needs review.

        Its class was mutated and no reported mutant matches, because the restriction removed
        this very mutant off the diff. Saying it matches nothing any more would contradict the
        census, the evidence CONV-202 keeps precisely so a restricted run can still re-identify.
        """
        with lane() as work:
            code, results, _ = work.run([mutant('KILLED', 11, indexes=(2,))], head=entry(),
                                        base=entry(), changed=(11,), census=[census_record(21)])
        self.assertEqual((code, states(results)), (1, ['needs re-confirmation']))
        action = results['dispositions']['entries'][0]['action']
        self.assertNotIn(mutation.REMAP_HINT, action)
        self.assertNotIn('no reported mutant matches', action)
        self.assertTrue(action.endswith('at least `checked_at`'), action)

    def test_a_module_that_did_not_finish_is_not_read_as_a_missing_mutant(self):
        """CONV-202 rule 5: absence judges nothing until the class's generated set is complete.

        The class is a target, so the lane holds evidence for it, but its deadline killed the
        analysis before any mutant or census record existed. That is the failure the lane's own
        budget produces; it must not be reported as the mutant having disappeared.
        """
        with lane() as work:
            code, results, _ = work.run([], report=False, timed_out=True, head=entry(),
                                        base=entry(), changed=(11,))
        self.assertEqual((results['modules'][0]['state'], states(results)),
                         ('timed out', ['needs re-confirmation']))
        action = results['dispositions']['entries'][0]['action']
        self.assertEqual(code, 1)
        self.assertNotIn(mutation.REMAP_HINT, action)
        self.assertNotIn('no reported mutant matches', action)
        self.assertTrue(action.endswith('at least `checked_at`'), action)


if __name__ == '__main__':
    unittest.main()
