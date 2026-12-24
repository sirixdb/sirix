"""Properties of the parsers of `spec_trace.py` over generated chapters, sources and waivers.

Each property builds a document from a model and requires the parser to return that model, so the
oracle is the generator, not a second parser.
"""
import json
import string
import unittest

from hypothesis import given, settings, strategies as st

from trace_fixture import ISSUE, requirement, spec_trace

settings.register_profile('trace', max_examples=150, deadline=None, derandomize=True)
settings.load_profile('trace')

NUMBERS = st.integers(min_value=0, max_value=999).map('{:03d}'.format)
IDS = st.builds('{}-{}'.format, st.text(string.ascii_uppercase, min_size=1, max_size=6), NUMBERS)
KINDS = st.text(string.ascii_lowercase, min_size=1, max_size=8)
# Text that would break a scanner which does not skip literals and comments.
NOISE = st.lists(st.sampled_from(
    ('{', '}', '(', ')', '@Verifies("ZZZ-999")', 'class X {', 'spec', '"', "'", 'x', ' ', '\\')),
    max_size=8).map(''.join)
PROSE = st.lists(st.sampled_from(
    ('It MUST hold.', 'See FIX-1.', '- a list item', '| a | b |', '**Status:** none', '`#`', '')),
    max_size=6).map('\n'.join)


def java_string(text):
    return json.dumps(text)


def java_decoy(noise):
    """Statements in which `noise` is only text."""
    comment = noise.replace('*/', '')
    return st.sampled_from((
        f'// {comment}\n', f'/* {comment} */\n', f'/** {comment}\n * {comment} */\n',
        f'static final String S = {java_string(noise)};\n',
        "static final char C = '{'; static final char D = '\\'';\n",
        'static final String B = """\n' + noise.replace('\\', '').replace('"""', '')
        .rstrip('"') + '\n""";\n'))


DECOYS = st.lists(NOISE.flatmap(java_decoy), max_size=3).map(''.join)


@st.composite
def annotated(draw):
    """The annotations of one element, as text, and the `(ID, kind)` list they state."""
    stated = draw(st.lists(st.tuples(IDS, st.none() | KINDS), max_size=3))
    space = draw(st.sampled_from(('', ' ', '\n    ')))
    lines = []
    for name, kind in stated:
        if kind is None:
            lines.append(f'@Verifies({space}"{name}")')
        else:
            pair = [f'value{space}= "{name}"', f'kind = "{kind}"']
            lines.append('@Verifies(' + f',{space}'.join(draw(st.permutations(pair))) + ')')
    if draw(st.booleans()):
        lines.insert(draw(st.integers(0, len(lines))), '@DisplayName("a (b) { @Verifies")')
    return draw(st.sampled_from(('\n  ', ' '))).join(lines), [(n, k or 'test') for n, k in stated]


@st.composite
def java_types(draw, names, depth=0):
    """A type's source, the references it states by label, the marks CONV-401 refuses because
    they carry no test, and whether the type holds a test at all."""
    name = next(names)
    marks, stated = draw(annotated())
    parts, expected, refused, tests = [], [], [], False
    for _ in range(draw(st.integers(0, 3))):
        method = next(names).lower()
        method_marks, method_stated = draw(annotated())
        body = draw(DECOYS).replace('static final ', '')
        parts.append(f'{draw(DECOYS)}  @Test {method_marks}\n  void {method}(final int a) {{\n{body}  }}\n')
        expected += [(f'{name}#{method}', *reference) for reference in method_stated]
        tests = True
    if depth < 2 and draw(st.booleans()):
        nested, inner, inner_refused, inner_tests = draw(java_types(names, depth + 1))
        parts.append(nested)
        expected += [(f'{name}${label}', *reference) for label, *reference in inner]
        refused += inner_refused
        tests = tests or inner_tests
    source = f'{draw(DECOYS)}{marks}\nfinal class {name} {{\n{"".join(parts)}}}\n'
    if tests:
        expected += [(name, *reference) for reference in stated]
    else:
        refused += ['malformed-reference'] * len(stated)
    return source, expected, refused, tests


def names():
    index = 0
    while True:
        index += 1
        yield f'T{index}'


class Files:
    """The generated sources, as the repository `JvmSources` reads them from."""

    def __init__(self, texts):
        self.texts = texts

    def with_suffix(self, *suffixes):
        return [path for path in self.texts if path.endswith(suffixes)]

    def read(self, path):
        return self.texts[path]


# @Verifies("CONV-401")
class ReferencePropertyTest(unittest.TestCase):

    @given(st.data())
    def test_a_java_source_maps_exactly_the_annotations_it_states(self, data):
        text, expected, refused, _ = data.draw(java_types(names()))
        path = 'a/src/test/java/T1.java'
        sources = spec_trace.JvmSources(Files({path: 'package a.b;\n' + text}))
        references = spec_trace.References()
        spec_trace.scan_jvm_tests(sources, sources.source(path), references)
        self.assertEqual(refused, [defect.rule for defect in references.defects])
        self.assertEqual(sorted(('a.b.' + label, name, kind) for label, name, kind in expected),
                         sorted((mapping.name, mapping.requirement, mapping.kind)
                                for mapping in references.mappings))

    @given(st.text(string.printable, max_size=30))
    def test_arguments_are_a_reference_or_refused(self, arguments):
        parsed = spec_trace.parse_verifies(arguments)
        if parsed is not None:
            name, kind = parsed
            self.assertRegex(name, r'\A[A-Z]+-[0-9]{3}\Z')
            self.assertRegex(kind, r'\A[a-z-]+\Z')
            self.assertIn(f'"{name}"', arguments)

    @given(st.text(st.sampled_from('/*"\'`\\${}\nab '), max_size=40), st.booleans())
    def test_blanking_keeps_every_offset(self, text, templates):
        lexed = spec_trace.lex(text, templates)
        for blanked in (lexed.code, lexed.plain):
            self.assertEqual(len(text), len(blanked))
            self.assertEqual([i for i, c in enumerate(text) if c == '\n'],
                             [i for i, c in enumerate(blanked) if c == '\n'])

    @given(st.lists(IDS, min_size=1, max_size=4), st.sampled_from(('// ', '/* ', '/** {@code ')),
           NOISE)
    def test_a_tag_names_every_listed_id(self, listed, opening, noise):
        text = f'{java_string(noise)};\n{opening}spec: {", ".join(listed)} */\n'
        references = spec_trace.References()
        source = spec_trace.JvmSource('src/main/java/T1.java', text)
        for offset, comment in source.comments:
            references.add_tags('T1.java', spec_trace.line_of(text, offset), comment)
        self.assertEqual([(name, 'T1.java', 2) for name in listed], references.tags)


@st.composite
def chapters(draw):
    """A chapter's text and the requirements it states."""
    numbers = draw(st.lists(NUMBERS, min_size=1, max_size=6, unique=True))
    stated, blocks = [], []
    for number in numbers:
        level = draw(st.sampled_from(('MUST', 'SHOULD', 'MAY')))
        status = draw(st.sampled_from(('partial', 'gap', 'designed', 'proposed', 'open')))
        title = draw(st.sampled_from(('A title', 'Title — with a dash', 'Quotes `a` and (b)')))
        body = draw(PROSE)
        block = requirement(f'FIX-{number}', title=title, text='It MUST hold.\n\n' + body,
                            Level=level, Status=status + draw(st.sampled_from(('', ' (later)', '; x'))))
        if draw(st.booleans()):
            block = '#' + block
        stated.append((f'FIX-{number}', title, level, status, ('It MUST hold.\n\n' + body).strip()))
        blocks.append(block)
        blocks.append(draw(st.sampled_from(('', '## Notes on FIX\n\ntext\n\n',
                                            '## Example\n\n```\n### FIX-1 — not one\n```\n\n'))))
    return '# FIX — Chapter\n\n' + ''.join(blocks), stated


# @Verifies("CONV-402")
class ChapterPropertyTest(unittest.TestCase):

    @given(chapters())
    def test_every_stated_requirement_is_read_once_and_whole(self, chapter):
        text, stated = chapter
        requirements, malformed, defects = spec_trace.parse_chapter('spec/FIX-fixture.md', text)
        self.assertEqual(([], []), (malformed, defects))
        self.assertEqual(stated, [(found.id, found.title, found.level, found.status, found.text)
                                  for found in requirements])
        for found in requirements:
            self.assertIn(found.id, text.splitlines()[found.line - 1])

    @given(chapters(), st.data())
    def test_a_dropped_field_is_always_named(self, chapter, data):
        text, _ = chapter
        lines = text.splitlines()
        candidates = [index for index, line in enumerate(lines) if line.startswith('- **')]
        index = data.draw(st.sampled_from(candidates))
        name = lines[index].partition('**')[2].partition(':**')[0]
        del lines[index]
        _, _, defects = spec_trace.parse_chapter('spec/FIX-fixture.md', '\n'.join(lines))
        self.assertEqual(['missing-field'], [defect.rule for defect in defects])
        self.assertIn(name, defects[0].message)


def waiver_file(waived, closed):
    entries = ''.join(f'\n  - id: {name}\n    issue: {ISSUE}' for name in sorted(waived)) or ' []'
    return f"schema: 1\nbacklog: {'closed' if closed else 'open'}\nwaivers:{entries}\n"


# @Verifies("CONV-404")
class WaiverPropertyTest(unittest.TestCase):

    @given(st.sets(NUMBERS, max_size=6), st.sets(NUMBERS, max_size=6), st.booleans(), st.booleans())
    def test_the_file_shrinks_or_the_check_fails(self, before, after, was_closed, is_closed):
        everything = ''.join(requirement(f'FIX-{number}') for number in sorted(before | after))
        requirements, _, _ = spec_trace.parse_chapter('spec/FIX-fixture.md', '# FIX\n\n' + everything)
        specification = spec_trace.Specification(
            {found.id: found for found in requirements}, set(), {'FIX'}, [], [])
        text = waiver_file({f'FIX-{number}' for number in after}, is_closed)
        base = waiver_file({f'FIX-{number}' for number in before}, was_closed)
        waivers, defects = spec_trace.waiver_findings(text, base, specification, {})
        self.assertEqual({f'FIX-{number}' for number in after}, set(waivers.issues))
        allowed = not was_closed or (is_closed and after <= before)
        self.assertEqual(allowed, not defects)


if __name__ == '__main__':
    unittest.main()
