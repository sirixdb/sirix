#!/usr/bin/env python3
"""Trace the specification to its tests, its code and the CI lanes that run them.

    spec_trace.py check [--base-sha SHA] [--blocking] [--output DIRECTORY] [--annotate]
        Report unmapped MUSTs, requirements no default lane verifies, and defects: dangling or
        malformed references, broken chapters, invalid waivers. With a base, also print the
        requirements the change touches. Exit 1 on a defect, 2 on input that cannot be judged.
    spec_trace.py select --base-sha SHA --output FILE
        Write the tests that verify the requirements of the changed main sources, for the PR
        mutation lane.

The requirements, with their stable IDs, are CONV-401 to CONV-406 in spec/CONV-conventions.md; the
tests in `tests/` are derived from them. Needs PyYAML and git; it never runs a build or a test.
"""
import argparse
import ast
from collections import defaultdict
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
import html
import importlib.util
import io
import itertools
import json
from pathlib import Path
import posixpath
import re
import shlex
import subprocess
import sys
import tokenize

import yaml

WAIVERS_FILE = 'spec/waivers.yml'
RETIRED_FILE = 'spec/RETIRED.md'
WORKFLOWS = '.github/workflows/'
FIXTURES = 'spec/tools/tests/fixtures/'
PR_MUTATION = Path(__file__).resolve().parents[2] / '.github/scripts/pr_mutation.py'

FIELDS = ('Level', 'Status', 'Since', 'Code', 'Verified by', 'Evidence class', 'Gap/note')
LEVELS = ('MUST', 'SHOULD', 'MAY')
STATUSES = ('enforced', 'partial', 'gap', 'designed', 'proposed', 'open')
DEFAULT_LANE, OPT_IN, NOT_RUN = 'default-lane', 'opt-in', 'not-run'
RANK = {DEFAULT_LANE: 0, OPT_IN: 1, NOT_RUN: 2}
UNMAPPED, PARTIAL = 'unmapped', 'partial'

COMMIT_ID = re.compile(r'[0-9a-f]{40}')
REQUIREMENT_ID = re.compile(r'[A-Z]+-\d{3}', re.ASCII)
CITATION = re.compile(r'(?<![\w-])([A-Z]+)-\d{3}(?!\w)', re.ASCII)
CHAPTER_FILE = re.compile(r'spec/([A-Z]+)-[^/]+\.md')
HEADING = re.compile(r'(#{1,6})\s+(.*?)\s*')
REQUIREMENT_LIKE = re.compile(r'[A-Za-z]+-\d+\b', re.ASCII)
REQUIREMENT_HEADING = re.compile(r'([A-Z]+)-\d{3} — \S.*', re.ASCII)
FIELD = re.compile(r'(?:^- |· )\*\*(' + '|'.join(map(re.escape, FIELDS)) + r'):\*\*', re.M)
LINK = re.compile(r'\]\(([^)\s]+)\)')
CODE_TAG = re.compile(r'(?<![\w-])spec:\s*([A-Za-z]+-\d+\b(?:\s*,\s*[A-Za-z]+-\d+\b)*)', re.ASCII)
KIND = re.compile(r'[a-z]+(?:-[a-z]+)*')
ISSUE = re.compile(r'https://github\.com/sirixdb/sirix/issues/[1-9]\d*', re.ASCII)
# GitHub refuses a step summary above 1 MiB.
SUMMARY_LIMIT = 900 * 1024


class TraceError(Exception):
    """Input the check cannot judge. It fails closed: exit status 2, never a pass."""


# --- repository ------------------------------------------------------------------------------

def git(root, *arguments):
    completed = subprocess.run(['git', '-C', str(root), '--literal-pathspecs', *arguments],
                               capture_output=True, check=False)
    if completed.returncode != 0:
        raise TraceError(f"git {' '.join(arguments)} failed: "
                         + completed.stderr.decode('utf-8', 'replace').strip())
    return completed.stdout.decode('utf-8', 'surrogateescape')


def merge_base(root, base):
    """The merge base of the checked-out revision and `base`, a full commit ID (CONV-402)."""
    if not COMMIT_ID.fullmatch(base):
        raise TraceError(f'--base-sha must be a full lowercase hexadecimal commit ID: {base!r}')
    try:
        return git(root, 'merge-base', '--end-of-options', base, 'HEAD').strip()
    except TraceError as error:
        raise TraceError(f'--base-sha {base} shares no history with the checkout: {error}') from None


class Repository:
    """The files git knows or would add, read once. Ignored files do not exist here."""

    def __init__(self, root):
        self.root = Path(root)
        self.untracked = self.listed('ls-files', '-z', '--others', '--exclude-standard')
        self.files = sorted(path for path in {*self.listed('ls-files', '-z'), *self.untracked}
                            if (self.root / path).is_file())
        self.directories = {''}
        for path in self.files:
            while path := posixpath.dirname(path):
                self.directories.add(path)
        self.texts = {}

    def listed(self, *arguments):
        return [path for path in git(self.root, *arguments).split('\0') if path]

    def read(self, path):
        if path not in self.texts:
            try:
                self.texts[path] = (self.root / path).read_text(encoding='utf-8')
            except (OSError, UnicodeDecodeError) as error:
                raise TraceError(f'{path} cannot be read: {error}') from None
        return self.texts[path]

    def read_at(self, commit, path):
        """The text of `path` at `commit`, or None when the commit does not have it."""
        if not git(self.root, 'ls-tree', '--name-only', '--end-of-options', commit, '--', path):
            return None
        return git(self.root, 'show', '--end-of-options', f'{commit}:{path}')

    def with_suffix(self, *suffixes):
        return [path for path in self.files if path.endswith(suffixes)]

    def changed(self, commit):
        """Paths that differ between `commit` and the working tree; a rename names both sides."""
        return sorted([*self.listed('diff', '--name-only', '-z', '--no-renames',
                                    '--end-of-options', commit, '--'), *self.untracked])


@dataclass(frozen=True, order=True)
class Defect:
    file: str
    line: int
    rule: str
    message: str


def line_of(text, offset):
    return text.count('\n', 0, offset) + 1


# --- chapters --------------------------------------------------------------------------------

def prose_lines(text):
    """`(number, line)` outside fenced code blocks."""
    fence = None
    for number, line in enumerate(text.splitlines(), 1):
        marker = re.match(r'\s*(```+|~~~+)', line)
        if fence is None and marker:
            fence = marker[1]
        elif fence is not None:
            if marker and marker[1].startswith(fence):
                fence = None
        else:
            yield number, line


def headings(text):
    """`(number, level, title)` of every heading."""
    for number, line in prose_lines(text):
        match = HEADING.fullmatch(line)
        if match:
            yield number, len(match[1]), match[2]


@dataclass
class Requirement:
    id: str
    title: str
    file: str
    line: int
    fields: dict
    text: str

    @property
    def level(self):
        return first_word(self.fields.get('Level', ''))

    @property
    def status(self):
        return first_word(self.fields.get('Status', ''))

    def code_paths(self):
        """Repository paths the *Code* field links."""
        links = (target.partition('#')[0] for target in LINK.findall(self.fields.get('Code', '')))
        directory = posixpath.dirname(self.file)
        return {posixpath.normpath(posixpath.join(directory, link)) for link in links
                if link and ':' not in link}


def first_word(value):
    return re.split(r'[\s,;.(]', value.strip(), maxsplit=1)[0]


def parse_chapter(path, text):
    """`(requirements, malformed heading texts, defects)` of one chapter file (CONV-101)."""
    prefix = CHAPTER_FILE.fullmatch(path)[1]
    lines = text.splitlines()
    marks = list(headings(text))
    requirements, malformed, defects = [], [], []
    for index, (number, level, title) in enumerate(marks):
        if level < 3 or not REQUIREMENT_LIKE.match(title):
            continue
        match = REQUIREMENT_HEADING.fullmatch(title)
        if not match or match[1] != prefix:
            malformed.append(title)
            defects.append(Defect(path, number, 'malformed-heading',
                                  f'"{title}" is not "{prefix}-NNN — <title>"'))
            continue
        # A requirement ends at the next heading of its depth, or at a requirement below it.
        end = next((other for other, depth, other_title in marks[index + 1:]
                    if depth <= level or REQUIREMENT_LIKE.match(other_title)), len(lines) + 1)
        fields, body = split_fields('\n'.join(lines[number:end - 1]).strip('\n'))
        name, _, heading = title.partition(' — ')
        requirement = Requirement(name, heading, path, number, fields, body)
        requirements.append(requirement)
        defects.extend(field_defects(requirement))
    return requirements, malformed, defects


def split_fields(block):
    """The CONV-101 fields that open a requirement, and the normative text after them."""
    head, _, body = block.partition('\n\n')
    if not FIELD.match(head):
        return {}, block.strip()
    marks = list(FIELD.finditer(head))
    ends = [mark.start() for mark in marks[1:]] + [len(head)]
    return ({mark[1]: head[mark.end():end].strip() for mark, end in zip(marks, ends)}, body.strip())


def field_defects(requirement):
    def defect(rule, message):
        return Defect(requirement.file, requirement.line, rule, f'{requirement.id} {message}')

    for name in FIELDS:
        if name not in requirement.fields:
            yield defect('missing-field', f'has no {name} field')
    if 'Level' in requirement.fields and requirement.level not in LEVELS:
        yield defect('invalid-field', f'has the unknown level "{requirement.level}"')
    if 'Status' in requirement.fields and requirement.status not in STATUSES:
        yield defect('invalid-field', f'has the unknown status "{requirement.status}"')


def table_rows(text, section):
    """`(line, cells)` of the table rows below every `## ` heading that starts with `section`."""
    inside = False
    for number, line in prose_lines(text):
        heading = HEADING.fullmatch(line)
        if heading and len(heading[1]) <= 2:
            inside = len(heading[1]) == 2 and heading[2].lower().startswith(section)
        elif inside and line.startswith('|'):
            yield number, [cell.strip() for cell in line.strip().strip('|').split('|')]


def parse_retired(text):
    return {cells[0] for _, cells in table_rows(text, 'retired')
            if REQUIREMENT_ID.fullmatch(cells[0])}


@dataclass
class Specification:
    requirements: dict
    retired: set
    prefixes: set
    malformed: list
    defects: list

    def knows(self, name):
        return name in self.requirements or name in self.retired

    def define(self, requirement):
        first = self.requirements.setdefault(requirement.id, requirement)
        if first is requirement and requirement.id not in self.retired:
            return
        where = (f'{RETIRED_FILE}, as retired' if first is requirement
                 else f'{first.file}:{first.line}')
        self.defects.append(Defect(requirement.file, requirement.line, 'duplicate-id',
                                   f'{requirement.id} is already in {where}'))


def read_specification(repository):
    paths = [path for path in repository.files if CHAPTER_FILE.fullmatch(path)]
    retired = (parse_retired(repository.read(RETIRED_FILE)) if RETIRED_FILE in repository.files
               else set())
    specification = Specification({}, retired, set(), [], [])
    for path in paths:
        text = repository.read(path)
        requirements, malformed, defects = parse_chapter(path, text)
        if not requirements and not malformed:
            continue  # a companion document, such as an inventory
        specification.prefixes.add(CHAPTER_FILE.fullmatch(path)[1])
        specification.malformed.extend(malformed)
        specification.defects.extend(defects)
        for requirement in requirements:
            specification.define(requirement)
        specification.defects.extend(trace_table_defects(path, text, requirements))
    if not specification.requirements:
        raise TraceError('no chapter of spec/ holds a requirement')
    return specification


def trace_table_defects(path, text, requirements):
    """Rows of the *Traceability* table that contradict the chapter (stale mappings)."""
    statuses = {requirement.id: requirement.status for requirement in requirements}
    for number, cells in table_rows(text, 'traceability'):
        name, status = cells[0], cells[-1]
        if not REQUIREMENT_ID.fullmatch(name) or 'see requirement' in status.lower():
            continue
        if name not in statuses:
            yield Defect(path, number, 'stale-mapping', f'{name} is not defined in this chapter')
        elif first_word(status) != statuses[name]:
            yield Defect(path, number, 'stale-mapping',
                         f'{name} is "{first_word(status)}" here and "{statuses[name]}" in its '
                         'requirement')


# --- documents -------------------------------------------------------------------------------

def anchors(text):
    """The fragment names GitHub gives a document's headings, and its explicit anchors."""
    found, seen = set(re.findall(r'<a\s+(?:id|name)="([^"]+)"', text)), defaultdict(int)
    for _, _, title in headings(text):
        plain = re.sub(r'\[([^\]]*)\]\([^)]*\)', r'\1', title)
        slug = re.sub(r'[^\w\- ]', '', plain.lower()).replace(' ', '-')
        found.add(f'{slug}-{seen[slug]}' if seen[slug] else slug)
        seen[slug] += 1
    return found


def document_findings(repository, specification):
    """Links and citations of the Markdown documents that lead nowhere."""
    exempt = {name for title in specification.malformed for name in REQUIREMENT_ID.findall(title)}
    targets = {}
    for path in repository.with_suffix('.md'):
        if path.startswith(FIXTURES):
            continue  # the tool's own fixtures cite what must not exist
        for number, line in prose_lines(repository.read(path)):
            yield from (Defect(path, number, 'dangling-citation', f'{name} is defined by no chapter')
                        for name in undefined_citations(line, specification) if name not in exempt)
            yield from (Defect(path, number, 'dangling-link', problem)
                        for problem in link_problems(repository, path, line, targets))


def undefined_citations(line, specification):
    """IDs with a chapter's prefix that the specification never held; other series are not ours."""
    return [match[0] for match in CITATION.finditer(line)
            if match[1] in specification.prefixes and not specification.knows(match[0])]


def link_problems(repository, path, line, targets):
    """Links of a specification document that lead nowhere; other documents are not checked."""
    if not path.startswith('spec/'):
        return []
    problems = (link_problem(repository, path, target, targets)
                for target in LINK.findall(re.sub(r'(`+).+?\1', '', line)))
    return [problem for problem in problems if problem]


def link_problem(repository, path, target, targets):
    if re.match(r'[a-zA-Z][a-zA-Z0-9+.-]*:', target):
        return None
    file, _, fragment = target.partition('#')
    resolved = (posixpath.normpath(posixpath.join(posixpath.dirname(path), file)) if file else path)
    if resolved in repository.directories:
        return None
    if resolved not in repository.files:
        return f'{target} links a file that does not exist'
    if fragment and resolved.endswith('.md'):
        if resolved not in targets:
            targets[resolved] = anchors(repository.read(resolved))
        if fragment not in targets[resolved]:
            return f'{target} links a heading that does not exist'
    return None


# --- Java, Kotlin and Groovy source ----------------------------------------------------------

LEXEME = re.compile(r'//|/\*|"""|"|\'|`')
WORD_BEFORE = re.compile(r'(`[^`\n]*`|[\w$]+)\s*$')
ANNOTATION = re.compile(r'@(?!interface\b)(?:[\w$]+\.)*([\w$]+)')
# A run starts at a word boundary, so that a Kotlin label such as `return@loop` opens none.
ANNOTATION_START = re.compile(r'(?<!\w)' + ANNOTATION.pattern)
MODIFIER = re.compile(r'(?:public|protected|private|internal|static|final|abstract|sealed|open|'
                      r'non-sealed|strictfp|synchronized|default|native|override|suspend|inline|'
                      r'data|inner|annotation|enum(?=\s+class\b))\b')
JAVA_TYPE = re.compile(r'(?<![.:\w$])(?:class|interface|enum|record)\s+([\w$]+)'
                       r'(?=\s*(?:[<({]|(?:extends|implements|permits)\b))')
KOTLIN_TYPE = re.compile(r'(?<![.:\w$])(?:class|interface|object)\s+([\w$]+|`[^`\n]*`)')
TEST_ANNOTATIONS = frozenset(('Test', 'ParameterizedTest', 'RepeatedTest', 'TestFactory',
                              'TestTemplate', 'Property', 'Example'))
SET_UP_ANNOTATIONS = frozenset(('BeforeEach', 'BeforeAll', 'Before', 'BeforeClass',
                                'BeforeProperty', 'BeforeTry', 'BeforeContainer'))
STRING = r'"((?:[^"\\\n]|\\.)*)"'
VERIFIES_ARGUMENTS = re.compile(rf'\s*{STRING}\s*')
NAMED_ARGUMENT = re.compile(rf'\s*(\w+)\s*=\s*{STRING}\s*')


def skip_string(text, start, quote, templates):
    """The offset after the string literal that opens at `start`."""
    index = start + len(quote)
    escapes = len(quote) == 1 or not templates  # a Kotlin raw string has no escapes
    while index < len(text):
        if text.startswith(quote, index):
            return index + len(quote)
        if text[index] == '\\' and escapes:
            index += 2
        elif templates and text.startswith('${', index):
            index = skip_template(text, index + 2)
        elif text[index] == '\n' and len(quote) == 1:
            return index
        else:
            index += 1
    return len(text)


def skip_template(text, index):
    """The offset after the `}` that closes a template opened before `index`."""
    depth = 1
    while index < len(text):
        lexeme = LEXEME.match(text, index)
        if lexeme:
            index = skip_lexeme(text, index, lexeme[0], True)
            continue
        depth += {'{': 1, '}': -1}.get(text[index], 0)
        index += 1
        if depth == 0:
            return index
    return len(text)


def skip_lexeme(text, start, opening, templates):
    if opening == '//':
        end = text.find('\n', start)
        return len(text) if end < 0 else end
    if opening == '/*':
        end = text.find('*/', start + 2)
        return len(text) if end < 0 else end + 2
    if opening == '`':
        match = re.compile(r'`[^`\n]*`?').match(text, start)
        return match.end()
    return skip_string(text, start, opening, templates and opening != "'")


@dataclass
class Lexed:
    """A source with everything that is not code blanked, offset by offset.

    `code` blanks comments and the contents of literals; `plain` blanks comments only.
    """
    code: str
    plain: str
    comments: list


def lex(text, templates=False):
    """Split a Java, Kotlin or Groovy source; `templates` reads `${...}` inside strings."""
    code, plain, comments, last = [], [], [], 0
    while True:
        lexeme = LEXEME.search(text, last)
        if not lexeme:
            break
        start, opening = lexeme.start(), lexeme[0]
        end = skip_lexeme(text, start, opening, templates)
        body = text[start:end]
        code.append(text[last:start])
        plain.append(text[last:start])
        if opening in ('//', '/*'):
            blank = re.sub(r'[^\n]', ' ', body)
            comments.append((start, body))
            code.append(blank)
            plain.append(blank)
        else:
            size = len(opening)
            closed = len(body) >= 2 * size and body.endswith(opening)
            tail = opening if closed else ''
            code.append(opening + re.sub(r'[^\n]', ' ', body[size:len(body) - len(tail)]) + tail)
            plain.append(body)
        last = end
    code.append(text[last:])
    plain.append(text[last:])
    return Lexed(''.join(code), ''.join(plain), comments)


def pairs(code):
    """Offsets of every opening bracket with its closing one; an unclosed one ends the file."""
    closing, stack = {}, []
    for match in re.finditer(r'[(){}\[\]]', code):
        if match[0] in '({[':
            stack.append(match.start())
        elif stack:
            closing[stack.pop()] = match.start()
    for start in stack:
        closing[start] = len(code)
    return closing


@dataclass
class Annotation:
    name: str
    arguments: object  # the text between the parentheses, or None without any
    offset: int


@dataclass
class Element:
    """A type, or an annotated method."""
    kind: str
    name: str
    offset: int
    annotations: list = field(default_factory=list)
    body: tuple = (0, 0)
    supertypes: tuple = ()
    owner: object = None

    def chain(self):
        """This element and the types around it, innermost first."""
        element = self
        while element is not None:
            yield element
            element = element.owner


class JvmSource:
    """The types, annotated methods and comments of one Java or Kotlin file."""

    def __init__(self, path, text):
        self.path, self.text = path, text
        self.kotlin = path.endswith('.kt')
        lexed = lex(text, templates=self.kotlin)
        self.code, self.plain, self.comments = lexed.code, lexed.plain, lexed.comments
        self.closing = pairs(self.code)
        package = re.search(r'^\s*package\s+([\w.]+)', self.code, re.M)
        self.package = package[1] if package else ''
        self.types = self.find_types()
        self.methods, self.strays = [], []
        self.attach_annotations()
        for element in self.types + self.methods:
            element.owner = self.enclosing(element.offset)

    def find_types(self):
        found = []
        for match in (KOTLIN_TYPE if self.kotlin else JAVA_TYPE).finditer(self.code):
            header_end, body = self.type_body(match.end())
            name = self.text[match.start(1):match.end(1)].strip('`')
            found.append(Element('type', name, match.start(), body=body,
                                 supertypes=self.supertypes(match.end(), header_end)))
        return found

    def type_body(self, index):
        """`(end of the header, body span)` of the type whose name ends at `index`."""
        while index < len(self.code):
            character = self.code[index]
            if character == '{':
                return index, (index, self.closing[index])
            if character in '([':
                index = self.closing[index]
            elif character in ';}' or (self.kotlin and character == '\n'
                                       and not self.header_continues(index)):
                break
            index += 1
        return index, (index, index)

    def header_continues(self, index):
        """Whether a Kotlin type header goes on after the line break at `index`."""
        before = self.code[:index].rstrip()[-1:]
        after = re.compile(r'\s*(?:[:,{(]|where\b)').match(self.code, index)
        return before in (':', ',') or after is not None

    def supertypes(self, start, end):
        header = self.code[start:end]
        depth_free = strip_balanced(strip_balanced(header, '(', ')'), '<', '>')
        if self.kotlin:
            _, _, listed = depth_free.partition(':')
            listed = re.split(r'\bwhere\b', listed)[0]
        else:
            listed = ','.join(re.findall(r'\b(?:extends|implements)\b(.*?)(?=\bimplements\b|'
                                         r'\bpermits\b|\Z)', depth_free, re.S))
        names = (re.match(r'\s*([\w$.]+)', part) for part in listed.split(','))
        return tuple(name[1].rpartition('.')[2] for name in names if name)

    def enclosing(self, offset):
        around = [element for element in self.types if element.body[0] < offset < element.body[1]]
        return max(around, key=lambda element: element.body[0], default=None)

    def annotation_at(self, index):
        match = ANNOTATION.match(self.code, index)
        if not match:
            return None, index
        opening = re.compile(r'\s*\(').match(self.code, match.end())
        # Kotlin and Java allow a space before the arguments; a `(` on the next line is one, too.
        if opening:
            start = opening.end() - 1
            end = self.closing[start]
            return Annotation(match[1], self.plain[start + 1:end], index), end + 1
        return Annotation(match[1], None, index), match.end()

    def attach_annotations(self):
        """Give each annotation to the type or method it precedes; the others are strays."""
        by_offset = {element.offset: element for element in self.types}
        index = 0
        while match := ANNOTATION_START.search(self.code, index):
            annotations, index = self.annotation_run(match.start())
            # `@interface` declares a type whose keyword starts after the `@`.
            element = by_offset.get(index + 1 if self.code.startswith('@', index) else index)
            if element is None:
                element = self.method_at(index)
                if element is not None:
                    self.methods.append(element)
            (self.strays if element is None else element.annotations).extend(annotations)

    def annotation_run(self, index):
        """The annotations from `index` on, modifiers between them skipped, and where they end."""
        annotations = []
        while True:
            index = re.compile(r'\s*').match(self.code, index).end()
            annotation, end = self.annotation_at(index)
            modifier = MODIFIER.match(self.code, index)
            if annotation:
                annotations.append(annotation)
                index = end
            elif modifier:
                index = modifier.end()
            else:
                return annotations, index

    def method_at(self, index):
        """The method declared at `index`, after its annotations and modifiers."""
        if self.kotlin and not re.compile(r'fun\b').match(self.code, index):
            return None
        stop = re.compile(r'[({};=@]').search(self.code, index)
        if not stop or stop[0] != '(':
            return None
        name = WORD_BEFORE.search(self.code, index, stop.start())
        if not name:
            return None
        parameters_end = self.closing[stop.start()]
        body = re.compile(r'[{;]').search(self.code, parameters_end)
        # A Kotlin expression body ends at its line, unless it opens a block on that line.
        if self.kotlin:
            line_end = self.code.find('\n', parameters_end)
            line_end = len(self.code) if line_end < 0 else line_end
            if not body or body.start() > line_end:
                span = (parameters_end, line_end)
                return Element('method', self.name_at(name), index, body=span)
        if not body or body[0] == ';':
            return Element('method', self.name_at(name), index, body=(parameters_end, parameters_end))
        return Element('method', self.name_at(name), index,
                       body=(parameters_end, self.closing[body.start()]))

    def name_at(self, match):
        return self.text[match.start(1):match.end(1)].strip('`')

    def binary_name(self, element):
        names = [part.name for part in element.chain() if part.kind == 'type'][::-1]
        return (self.package + '.' if self.package else '') + '$'.join(names)

    def label(self, element):
        name = self.binary_name(element)
        return f'{name}#{element.name}' if element.kind == 'method' else name


def strip_balanced(text, opening, closing):
    """`text` without what stands between the outermost brackets, brackets included."""
    kept, depth = [], 0
    for character in text:
        if character == opening:
            depth += 1
        elif character == closing and depth:
            depth -= 1
        elif not depth:
            kept.append(character)
    return ''.join(kept)


# --- references ------------------------------------------------------------------------------

@dataclass
class Mapping:
    """One `@Verifies`: the requirement, and the test type or method that carries it."""
    requirement: str
    kind: str
    source: object
    element: object
    line: int

    @property
    def name(self):
        return self.source.label(self.element)


def parse_verifies(arguments):
    """`(requirement, kind)`, or None when the arguments are not in CONV-401's form."""
    if arguments is None:
        return None
    single = VERIFIES_ARGUMENTS.fullmatch(arguments)
    if single:
        values = {'value': single[1]}
    else:
        parts = [NAMED_ARGUMENT.fullmatch(part) for part in arguments.split(',')]
        if not all(parts) or len({part[1] for part in parts}) != len(parts):
            return None
        values = {part[1]: part[2] for part in parts}
    if not {'value'} <= values.keys() <= {'value', 'kind'}:
        return None
    kind = values.get('kind', 'test')
    if not REQUIREMENT_ID.fullmatch(values['value']) or not KIND.fullmatch(kind):
        return None
    return values['value'], kind


@dataclass
class References:
    mappings: list = field(default_factory=list)
    tags: list = field(default_factory=list)  # (requirement, file, line)
    defects: list = field(default_factory=list)

    def add_verifies(self, source, element, arguments, line):
        parsed = parse_verifies(arguments)
        if parsed and element is not None:
            self.mappings.append(Mapping(*parsed, source, element, line))
            return
        problem = ('belongs to no test type or test method' if parsed else
                   'must name one requirement ID as a string literal, and optionally a kind')
        self.defects.append(Defect(source.path, line, 'malformed-reference',
                                   f'@Verifies {problem}'))

    def add_tags(self, path, line, comment):
        for match in CODE_TAG.finditer(comment):
            for name in re.split(r'\s*,\s*', match[1]):
                where = line + comment.count('\n', 0, match.start())
                if REQUIREMENT_ID.fullmatch(name):
                    self.tags.append((name, path, where))
                else:
                    self.defects.append(Defect(path, where, 'malformed-reference',
                                               f'spec: {name} is not a requirement ID'))


def is_jvm_test(path):
    return '/src/test/' in path


def scan_jvm_tests(sources, source, references):
    for element in source.types + source.methods:
        marks = [annotation for annotation in element.annotations
                 if annotation.name == 'Verifies']
        if not marks:
            continue
        carrier = element if sources.tests_of(source, element) else None
        for annotation in marks:
            references.add_verifies(source, carrier, annotation.arguments,
                                    line_of(source.text, annotation.offset))
    for annotation in source.strays:
        if annotation.name == 'Verifies':
            references.add_verifies(source, None, annotation.arguments,
                                    line_of(source.text, annotation.offset))


class PythonSource:
    """The test classes, test methods and comments of one Python file."""

    MARKER = re.compile(r'#\s*@Verifies\b\s*(?:\((.*)\))?\s*')

    def __init__(self, path, text):
        self.path, self.text = path, text
        try:
            tokens = list(tokenize.generate_tokens(io.StringIO(text).readline))
            tree = ast.parse(text)
        except (SyntaxError, ValueError, tokenize.TokenError) as error:
            raise TraceError(f'{path} does not parse: {error}') from None
        lines = text.splitlines()
        self.comments = [(token.start[0], token.string) for token in tokens
                         if token.type == tokenize.COMMENT]
        # A marker is a comment on a line of its own.
        self.lone = {number: comment for number, comment in self.comments
                     if lines[number - 1].lstrip().startswith('#')}
        self.elements = []
        self.at_line = {}
        self.collect(tree, None)

    def collect(self, node, owner):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                element = self.add(child, 'type', owner)
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                element = self.add(child, 'method', owner)
            else:
                element = owner
            self.collect(child, element)

    def add(self, node, kind, owner):
        name = node.name if owner is None else f'{owner.name}.{node.name}'
        decorators = [decorator_name(decorator) for decorator in node.decorator_list]
        element = Element(kind, name, node.lineno, annotations=decorators, owner=owner)
        self.elements.append(element)
        first = min([node.lineno] + [decorator.lineno for decorator in node.decorator_list])
        while first - 1 in self.lone:
            first -= 1
        for number in range(first, node.lineno):
            if number in self.lone:
                self.at_line[number] = element
        return element

    def is_test(self, element):
        """A method unittest runs, or a class that declares or nests one."""
        if element.kind == 'method':
            return element.name.rpartition('.')[2].startswith('test')
        return any(other.kind == 'method' and self.is_test(other)
                   and any(part is element for part in other.chain())
                   for other in self.elements)

    def label(self, element):
        return f'{self.path}::{element.name}'


def decorator_name(node):
    node = node.func if isinstance(node, ast.Call) else node
    return node.attr if isinstance(node, ast.Attribute) else getattr(node, 'id', '')


def scan_python_tests(source, references):
    for number, comment in sorted(source.lone.items()):
        marker = PythonSource.MARKER.fullmatch(comment)
        if marker:
            element = source.at_line.get(number)
            if element is not None and not source.is_test(element):
                element = None
            references.add_verifies(source, element, marker[1], number)


def scan_references(repository, sources):
    """Every `@Verifies` and every `spec:` tag of the repository (CONV-401)."""
    references = References()
    for path in repository.with_suffix('.java', '.kt', '.py'):
        if path.startswith(FIXTURES):
            continue
        text = repository.read(path)
        verifies, tagged = 'Verifies' in text, 'spec:' in text
        if not verifies and not tagged:
            continue
        if path.endswith('.py'):
            source = PythonSource(path, text)
            scan_python_tests(source, references)
            comments = source.comments
        else:
            source = sources.source(path)
            if verifies and is_jvm_test(path):
                scan_jvm_tests(sources, source, references)
            comments = [(line_of(text, offset), comment) for offset, comment in source.comments
                        if 'spec:' in comment]
        for line, comment in comments:
            references.add_tags(path, line, comment)
    return references


def reference_findings(specification, references):
    """References to requirements that do not exist, or no longer do."""
    cited = [(mapping.requirement, mapping.source.path, mapping.line,
              f'@Verifies("{mapping.requirement}")') for mapping in references.mappings]
    cited += [(name, path, line, f'spec: {name}') for name, path, line in references.tags]
    for name, path, line, form in cited:
        if name in specification.retired:
            yield Defect(path, line, 'retired-id', f'{form} names a retired requirement')
        elif name not in specification.requirements:
            yield Defect(path, line, 'unknown-id',
                         f'{form} names a requirement that no chapter defines')


# --- Gradle build scripts --------------------------------------------------------------------

REGISTER = re.compile(r'\btasks\.(?:register|create)\s*\(\s*')
NAMED = re.compile(r'\btasks\.named\s*\(\s*')
QUOTED = re.compile(r'\'([^\'\n]*)\'|"([^"\n]*)"')
HAS_PROPERTY = re.compile(r'\bif\s*\(\s*(?:project\.)?hasProperty\s*\(')
BRANCH = re.compile(r'\b(?:if\s*\(|else\b)')
CONFIGURATION = re.compile(r'''(?<![\w.'"])(\w+)(?:\.configure)?\s*\{'''
                           r'''|\btasks\b([^;\n{]*(?:\{[^{}]*\})?[^;\n{]*)\.configureEach\s*\{''')
WITH_TYPE = re.compile(r'\.\s*withType\s*\(\s*(\w+)')
WITH_TYPE_TEST = re.compile(r'\s*\.\s*withType\s*\(\s*Test\s*\)\s*')
LITERAL_FIRST = re.compile(r'\s*\(?\s*[\'"]')
IMPLIED = {'check': {'test'}, 'build': {'check'}}
UNDECIDED = object()


@dataclass
class TestTask:
    """What the build scripts say about one Gradle task of a module."""
    includes: list = field(default_factory=list)
    include_paths: list = field(default_factory=list)
    exclude_paths: list = field(default_factory=list)
    include_tags: list = field(default_factory=list)
    exclude_tags: list = field(default_factory=list)  # (tag, project property that activates it)
    properties: dict = field(default_factory=dict)
    depends: set = field(default_factory=set)
    is_test: bool = False
    selection_undecided: bool = False


def quoted(text):
    return [first or second for first, second in QUOTED.findall(text)]


class BuildScript:
    """The test tasks of one build script and how they depend on each other.

    A task whose name the script computes is kept as a pattern: `"mode${x}Test"` is `mode*Test`.
    """

    def __init__(self, text):
        lexed = lex(text, templates=True)
        self.code, self.plain = lexed.code, lexed.plain
        self.closing = pairs(self.code)
        self.tasks = defaultdict(TestTask)
        self.registered = self.find_tasks(REGISTER)
        self.variables = self.find_variables()
        for offset, name, end in self.registered:
            if re.match(r'\s*,\s*Test\b', self.code[end:]):
                self.tasks[name].is_test = True
            self.configure([name], self.block_after(self.closing.get(
                self.code.find('(', offset), end) + 1))
        self.find_configurations()

    def find_tasks(self, pattern):
        """`(offset, task name, end of the name)` of every `tasks.xxx('name'`."""
        found = []
        for match in pattern.finditer(self.code):
            name = QUOTED.match(self.plain, match.end())
            if name:
                text = re.sub(r'\$\{[^}]*\}|\$\w+', '*', name[1] or name[2] or '')
                found.append((match.start(), text, name.end()))
        return found

    def find_variables(self):
        variables = {}
        tasks = self.registered + self.find_tasks(NAMED)
        for match in re.finditer(r'\bdef\s+(\w+)\s*=', self.code):
            end = self.statement_end(match.end())
            names = [name for offset, name, _ in tasks if match.end() <= offset < end]
            if names:
                variables[match[1]] = names
        return variables

    def statement_end(self, index):
        while index < len(self.code):
            character = self.code[index]
            if character in '({[':
                index = self.closing[index]
            elif character == '\n' and self.code[:index].rstrip()[-1:] not in (',', '='):
                return index
            index += 1
        return len(self.code)

    def block_after(self, index):
        """The span of the closure that starts right after `index`, or an empty one."""
        opening = re.compile(r'\s*(?:\.configure\s*)?\{').match(self.code, index)
        if not opening:
            return index, index
        return opening.end(), self.closing[opening.end() - 1]

    def names(self, expression, offset):
        """Tasks a dependsOn argument names: strings, `tasks.named`, variables, bare names."""
        found = [name.rpartition(':')[2]
                 for name in quoted(self.plain[offset:offset + len(expression)])]
        for word in re.findall(r'(?<![.\w])(\w+)\b(?!\s*[.(])', expression):
            found.extend(self.variables.get(word, [word]))
        for word in re.findall(r'(?<![.\w])(\w+)(?=\.)', expression):
            found.extend(self.variables.get(word, []))
        return found

    def find_configurations(self):
        for match in CONFIGURATION.finditer(self.code):
            span = (match.end(), self.closing[match.end() - 1])
            if match[2] is None:
                targets = self.variables.get(match[1], ['test'] if match[1] == 'test' else [])
                self.configure(targets, span)
            else:
                self.configure_each(match[2], span)
        for offset, name, _ in self.find_tasks(NAMED):
            self.configure([name], self.block_after(self.closing[self.code.find('(', offset)] + 1))
        for match in re.finditer(r'(?<![\w.])(\w+)\.dependsOn\b', self.code):
            end = self.statement_end(match.end())
            for target in self.variables.get(match[1], [match[1]]):
                self.tasks[target].depends.update(
                    self.names(self.code[match.end():end], match.end()))

    def configure(self, targets, span):
        for target in targets:
            self.apply(self.tasks[target], *span)

    def configure_each(self, chain, span):
        """A `tasks...configureEach` block, which configures every task the chain selects.

        `withType(Test)` names them all and is read like a `test` block; any other chain that can
        reach a test task is beyond the reading, so what it would supply is undecided instead.
        """
        types = WITH_TYPE.findall(chain)
        if types and 'Test' not in types:
            return
        task = self.tasks['*']
        if WITH_TYPE_TEST.fullmatch(chain):
            self.apply(task, *span)
            return
        beyond = TestTask()
        self.apply(beyond, *span)
        for name in beyond.properties:
            task.properties[name] = UNDECIDED
        if (beyond.includes or beyond.include_paths or beyond.exclude_paths
                or beyond.include_tags or beyond.exclude_tags):
            task.selection_undecided = True

    def apply(self, task, start, end):
        def calls(name):
            for match in re.compile(rf'(?<![\w.]){name}\b').finditer(self.code, start, end):
                yield match.start(), match.end(), min(self.statement_end(match.end()), end)

        def values(name):
            # `include 'x'` or `include('x')`, never the named argument of `fileTree(include: 'x')`.
            return [value for _, begin, stop in calls(name)
                    if LITERAL_FIRST.match(self.plain[begin:stop])
                    for value in quoted(self.plain[begin:stop])]

        task.includes += values('includeTestsMatching')
        task.include_paths += values('include')
        task.exclude_paths += values('exclude')
        task.include_tags += values('includeTags')
        task.exclude_tags += [(tag, self.guard(offset, start))
                              for offset, begin, stop in calls('excludeTags')
                              if LITERAL_FIRST.match(self.plain[begin:stop])
                              for tag in quoted(self.plain[begin:stop])]
        for offset, begin, stop in calls('systemProperty'):
            name, value = property_default(self.plain[begin:stop])
            if name:
                decided = value is not None and self.block(offset, start, BRANCH) is None
                task.properties[name] = value if decided else UNDECIDED
        for _, begin, stop in calls('dependsOn'):
            task.depends.update(self.names(self.code[begin:stop], begin))

    def block(self, offset, start, opening):
        """The text before the brace of the first block `opening` opens that holds `offset`."""
        for match in opening.finditer(self.code, start, offset):
            brace = self.code.find('{', match.end())
            if brace < offset < self.closing.get(brace, 0):
                return self.plain[match.end():brace]
        return None

    def guard(self, offset, start):
        """The project property whose `if (project.hasProperty(...))` holds `offset`."""
        literals = quoted(self.block(offset, start, HAS_PROPERTY) or '')
        return literals[0] if literals else None


def property_default(arguments):
    """`(name, value)` of a `systemProperty` call; either is None when the build computes it."""
    literals = quoted(arguments)
    if not literals or not LITERAL_FIRST.match(arguments):
        return None, None
    name = literals[0]
    if re.fullmatch(r'\s*\(?\s*([\'"])[^\'"]*\1\s*,\s*([\'"])[^\'"]*\2\s*\)?\s*', arguments):
        return name, literals[1]
    if 'System.getProperty' in arguments and len(literals) == 3:
        return name, literals[2]
    boolean = re.fullmatch(r'.*,\s*(true|false)\s*\)?\s*', arguments, re.S)
    return name, boolean[1] if boolean else None


class Module:
    """A Gradle module: its directory and its tasks, those the root script adds included."""

    def __init__(self, name, directory, scripts):
        self.name, self.directory = name, directory
        self.scripts = scripts

    def tasks_named(self, name):
        return [script.tasks[known] for script in self.scripts for known in list(script.tasks)
                if fnmatchcase(name, known) or fnmatchcase(known, name)]

    def closure(self, names, excluded):
        """The tasks a build runs when asked for `names`, less `excluded` ones."""
        pending, reached = list(names), set()
        while pending:
            name = pending.pop()
            if name in reached or name in excluded:
                continue
            reached.add(name)
            pending.extend(IMPLIED.get(name, ()))
            for task in self.tasks_named(name):
                pending.extend(task.depends)
        return reached

    def selects(self, name, candidate, tags, properties):
        """Whether test task `name` selects a test, before the test's own conditions."""
        tasks = self.tasks_named(name)
        if name != 'test' and not any(task.is_test for task in tasks):
            return False
        includes = [pattern for task in tasks for pattern in task.includes]
        paths = [pattern for task in tasks for pattern in task.include_paths]
        required = {tag for task in tasks for tag in task.include_tags}
        file = candidate.top_level.replace('.', '/') + '.class'
        return (not any(task.selection_undecided for task in tasks)
                and (not includes or any(candidate.matches(pattern) for pattern in includes))
                and (not paths or any(ant_match(pattern, file) for pattern in paths))
                and not any(ant_match(pattern, file)
                            for task in tasks for pattern in task.exclude_paths)
                and (not required or bool(required & tags))
                and not any(tag in tags and (guard is None or guard in properties)
                            for task in tasks for tag, guard in task.exclude_tags))

    def defaults(self, name):
        """System properties the build script gives the task; isolated tasks copy `test`'s."""
        values = {}
        for task in self.tasks_named('test') + self.tasks_named(name):
            values.update(task.properties)
        return values


def ant_match(pattern, path):
    parts = re.split(r'(\*\*/|\*\*|\*)', pattern)
    translate = {'**/': '(?:.*/)?', '**': '.*', '*': '[^/]*'}
    return re.fullmatch(''.join(translate.get(part, re.escape(part)) for part in parts),
                        path) is not None


@dataclass(frozen=True)
class Candidate:
    """A test as Gradle's filters see it."""
    binary_name: str
    method: str

    @property
    def top_level(self):
        return self.binary_name.partition('$')[0]

    def matches(self, pattern):
        """Gradle's `--tests` syntax: a class, a method, with `*`; a simple name if capitalized."""
        names = {self.top_level, self.binary_name}
        if pattern[:1].isupper():
            names |= {name.rpartition('.')[2] for name in names}
        names |= {f'{name}.{self.method}' for name in names}
        expression = '.*'.join(re.escape(part) for part in pattern.split('*'))
        return any(re.fullmatch(expression, name) for name in names)


def read_build_script(repository, path):
    return BuildScript(repository.read(path) if path in repository.files else '')


def read_modules(repository):
    settings = (lex(repository.read('settings.gradle'), templates=True).plain
                if 'settings.gradle' in repository.files else '')
    directories = {name: directory for name, directory in re.findall(
        r"project\(\s*['\"]:([\w-]+)['\"]\s*\)\.projectDir\s*=\s*file\(\s*['\"]([^'\"]+)['\"]",
        settings)}
    root = read_build_script(repository, 'build.gradle')
    return {name: Module(name, directories.get(name, name), [
        root, read_build_script(repository, f'{directories.get(name, name)}/build.gradle')])
        for name in re.findall(r"['\"]:([\w-]+)['\"]", ' '.join(
            re.findall(r'\binclude\b[^\n]*', settings)))}


# --- CI lanes --------------------------------------------------------------------------------

SYSTEMS = (('ubuntu', 'LINUX'), ('macos', 'MAC'), ('windows', 'WINDOWS'))
PULL_REQUEST_EVENTS = ('pull_request', 'pull_request_target', 'push')


@dataclass
class GradleRun:
    """One `gradlew` command of a lane."""
    tasks: list = field(default_factory=list)  # (module name or None for every module, task)
    excluded: list = field(default_factory=list)
    tests: list = field(default_factory=list)
    properties: dict = field(default_factory=dict)
    project_properties: set = field(default_factory=set)
    environment: dict = field(default_factory=dict)
    system: object = None

    def tasks_of(self, module):
        def names(listed):
            return {task for owner, task in listed if owner in (None, module.name)}
        return module.closure(names(self.tasks), names(self.excluded))


@dataclass
class Lane:
    label: str
    default: bool
    gradle: list
    discoveries: list  # (directory, file pattern) of unittest discover


def load_yaml(path, text, loader):
    try:
        return yaml.load(text, Loader=loader)
    except (yaml.YAMLError, ValueError) as error:
        raise TraceError(f'{path} is not valid YAML: {error}') from None


def mapping_of(value, path, what):
    if isinstance(value, dict):
        return value
    raise TraceError(f'{path}: {what} is not a mapping')


def runs_by_default(triggers):
    """Whether pull requests, or pushes to a branch that is no release branch, start it."""
    if isinstance(triggers, str):
        triggers = [triggers]
    if isinstance(triggers, list):
        triggers = dict.fromkeys(triggers, '')
    if 'pull_request' in triggers or 'pull_request_target' in triggers:
        return True
    if 'push' not in triggers:
        return False
    push = triggers['push'] or {}
    if 'branches' in push:
        branches = push['branches']
        return any(not branch.startswith('release/')
                   for branch in ([branches] if isinstance(branches, str) else branches))
    return 'tags' not in push


def allows_default_events(condition):
    events = re.findall(r"github\.event_name\s*==\s*'(\w+)'", condition or '')
    return not events or any(event in PULL_REQUEST_EVENTS for event in events)


def matrix_combinations(strategy):
    matrix = strategy.get('matrix') if isinstance(strategy, dict) else None
    if not isinstance(matrix, dict):
        return [{}]
    # An expression in place of a list is computed at run time: its values are not known here.
    matrix = {name: values for name, values in matrix.items() if isinstance(values, list)}
    axes = {name: values for name, values in matrix.items()
            if name not in ('include', 'exclude')}
    combinations = [dict(zip(axes, values)) for values in itertools.product(*axes.values())]
    combinations = [combination for combination in combinations if not any(
        entry.items() <= combination.items() for entry in matrix.get('exclude') or [])]
    if not axes:
        combinations = []
    for entry in matrix.get('include') or []:
        shared = {name: value for name, value in entry.items() if name in axes}
        extended = [combination for combination in combinations
                    if shared.items() <= combination.items()] if axes else []
        for combination in extended:
            combination.update(entry)
        if not extended:
            combinations.append(dict(entry))
    return combinations or [{}]


def substitute(text, combination):
    """`text` with matrix values filled in and every other expression dropped."""
    def value(match):
        current = combination
        path = re.fullmatch(r'\s*matrix\.([\w.-]+)\s*', match[1])
        for part in path[1].split('.') if path else ():
            current = current.get(part) if isinstance(current, dict) else None
        return current if path and isinstance(current, str) else ''
    return re.sub(r'\$\{\{(.*?)\}\}', value, text, flags=re.S)


def shell_commands(script, path):
    """The token lists of the commands that start Gradle or a unittest discovery."""
    for line in script.replace('\\\n', ' ').splitlines():
        if 'gradlew' in line or 'unittest' in line:
            yield from split_commands(line, path)


def split_commands(line, path):
    """The commands of one shell line, without the operators and comments between them."""
    lexer = shlex.shlex(line, posix=True, punctuation_chars=';&|')
    lexer.whitespace_split = True
    try:
        tokens = list(lexer)
    except ValueError as error:
        raise TraceError(f'{path}: a workflow command cannot be split ({error}): '
                         f'{line.strip()}') from None
    groups = itertools.groupby(tokens, key=lambda token: bool(token) and set(token) <= set(';&|'))
    return [list(command) for operator, command in groups if not operator]


def parse_gradle(command, environment, system):
    """The run of a command whose program is `gradlew`, or None."""
    assignments = list(itertools.takewhile(re.compile(r'\w+=').match, command))
    rest = command[len(assignments):]
    if not rest or posixpath.basename(rest[0]) != 'gradlew':
        return None
    run = GradleRun(environment={**environment, **dict(part.split('=', 1) for part in assignments)},
                    system=system)
    arguments = iter(rest[1:])
    for argument in arguments:
        if argument in ('-x', '--exclude-task'):
            run.excluded.append(task_path(next(arguments, '')))
        elif argument == '--tests':
            run.tests.append(next(arguments, ''))
        elif argument.startswith('-D'):
            name, _, value = argument[2:].partition('=')
            run.properties[name] = value
        elif argument.startswith('-P'):
            run.project_properties.add(argument[2:].partition('=')[0])
        elif not argument.startswith('-'):
            run.tasks.append(task_path(argument))
    return run


def task_path(argument):
    """`(module, task)`; without a path the task is every module's, with `:` the root project's."""
    module, separator, task = argument.rpartition(':')
    return module.strip(':') if separator else None, task


def parse_discovery(command, directory):
    """`(directory, pattern)` of a `python -m unittest discover` command, or None."""
    if 'python' not in posixpath.basename(command[0]) or 'discover' not in command:
        return None
    options = dict(zip(command, command[1:]))
    return (posixpath.normpath(posixpath.join(directory, options.get('-s', '.'))),
            options.get('-p', 'test*.py'))


def read_job(path, job_name, job, default):
    """The lanes of one job: one per matrix combination, those that run no test left out."""
    if 'uses' in job:
        return
    steps = job.get('steps')
    if not isinstance(steps, list) or not all(isinstance(step, dict) for step in steps):
        raise TraceError(f'{path}: the steps of job {job_name} are not a list of mappings')
    for combination in matrix_combinations(job.get('strategy')):
        label = f"{posixpath.basename(path)} / {substitute(job.get('name', job_name), combination)}"
        # A step restricted to other events makes the job a second, opt-in lane.
        lanes = {is_default: Lane(label, is_default, [], []) for is_default in (True, False)}
        for step in steps:
            read_step(path, job, step, combination,
                      lanes[default and allows_default_events(step.get('if'))])
        yield from (lane for lane in lanes.values() if lane.gradle or lane.discoveries)


def read_step(path, job, step, combination, lane):
    """Add the test commands of one step to its lane."""
    runner = substitute(str(job.get('runs-on', '')), combination)
    system = next((name for prefix, name in SYSTEMS if runner.startswith(prefix)), None)
    environment = {name: substitute(value, combination)
                   for scope in (job.get('env'), step.get('env')) if isinstance(scope, dict)
                   for name, value in scope.items()}
    for command in shell_commands(substitute(step.get('run', ''), combination), path):
        run = parse_gradle(command, environment, system)
        discovery = parse_discovery(command, step.get('working-directory', '.'))
        if run:
            lane.gradle.append(run)
        elif discovery:
            lane.discoveries.append(discovery)


def read_workflow(path, text):
    """`(jobs by name, whether pull requests or pushes start the workflow)`."""
    # BaseLoader keeps the trigger key `on` a string.
    document = mapping_of(load_yaml(path, text, yaml.BaseLoader), path, 'the workflow')
    jobs = mapping_of(document.get('jobs'), path, 'jobs')
    if 'on' not in document:
        raise TraceError(f'{path}: the workflow has no trigger')
    return ({name: mapping_of(job, path, f'job {name}') for name, job in jobs.items()},
            runs_by_default(document['on']))


def called_workflows(jobs):
    """Reusable workflows of this repository that the jobs call on default events."""
    return {posixpath.normpath(job['uses']) for job in jobs.values()
            if job.get('uses') and allows_default_events(job.get('if'))}


def read_lanes(repository):
    """Every job that starts Gradle or a Python test discovery (CONV-403)."""
    workflows = {path: read_workflow(path, repository.read(path)) for path in repository.files
                 if path.startswith(WORKFLOWS) and path.endswith(('.yml', '.yaml'))}
    pending = [path for path, (_, by_default) in workflows.items() if by_default]
    default = set()
    while pending:
        path = pending.pop()
        if path in workflows and path not in default:
            default.add(path)
            pending.extend(called_workflows(workflows[path][0]))
    return [lane for path, (jobs, _) in workflows.items() for name, job in jobs.items()
            for lane in read_job(path, name, job,
                                 path in default and allows_default_events(job.get('if')))]


# --- conditions of a test --------------------------------------------------------------------

ASSUMPTION = re.compile(r'\bassume(True|False)\s*\(')
SETTING = re.compile(r'\b(System\.getProperty|Boolean\.getBoolean|System\.getenv)\s*\(\s*')
OPERAND = r'(?:^|&&)\s*((?:\s*!)*)\s*'
ENDS = r'\s*(?:&&|,|$)'
EQUALS = r'\s*\.\s*equals(IgnoreCase)?\s*\(\s*'
ALONE = re.compile(rf'{OPERAND}$')
PARSED = re.compile(rf'{OPERAND}Boolean\.parseBoolean\s*\(\s*$')
COMPARED_FIRST = re.compile(rf'{OPERAND}{STRING}{EQUALS}$')
COMPARED_LAST = re.compile(rf'{EQUALS}{STRING}\s*\){ENDS}')
NULL_TEST = re.compile(rf'\s*([=!])=\s*null\b{ENDS}')
CLOSED = re.compile(rf'\s*\){ENDS}')
ALONE_ENDS = re.compile(ENDS)
JVM_PROPERTY = re.compile(r'(?:java|os|user|file|path|line|sun|jdk|native)\.')
OS_CONDITIONS = {'EnabledOnOs': True, 'DisabledOnOs': False}
SETTING_CONDITIONS = {'EnabledIfSystemProperty': (True, 'property'),
                      'DisabledIfSystemProperty': (False, 'property'),
                      'EnabledIfEnvironmentVariable': (True, 'variable'),
                      'DisabledIfEnvironmentVariable': (False, 'variable')}
SETTING_LABELS = {'property': 'system property', 'variable': 'environment variable'}


@dataclass(frozen=True)
class Fork:
    """What the test JVM of one lane is given.

    A property whose value the build script leaves open is `UNDECIDED`: no condition holds for it.
    """
    properties: dict
    environment: dict
    system: object


@dataclass(frozen=True)
class Condition:
    """Holds for a fork, or yields the reason why the test does not run there."""
    reason: str
    kind: str = 'never'  # 'never', 'system', 'property' or 'variable'
    name: str = ''
    accepts: object = None

    def holds(self, fork):
        if self.kind == 'never':
            return False
        if self.kind == 'system':
            return self.accepts(fork.system)
        values = fork.properties if self.kind == 'property' else fork.environment
        value = values.get(self.name)
        return value is not UNDECIDED and self.accepts(value)


def undecidable(name):
    return Condition(f'conditional on @{name}')


def setting_condition(kind, name, accepts, wanted):
    verb = 'needs' if wanted else 'refuses'
    return Condition(f'{verb} {SETTING_LABELS[kind]} {name}', kind, name, accepts)


def annotation_condition(annotation):
    """The condition a JUnit annotation states, or None for any other annotation."""
    name, arguments = annotation.name, annotation.arguments or ''
    if name in ('Disabled', 'Ignore'):
        return Condition('disabled')
    if name in OS_CONDITIONS:
        systems, wanted = set(re.findall(r'\b(LINUX|MAC|WINDOWS)\b', arguments)), OS_CONDITIONS[name]
        if not systems:
            return undecidable(name)
        return Condition(('runs only on ' if wanted else 'does not run on ')
                         + ', '.join(sorted(systems)), 'system',
                         accepts=lambda system: system is not None and (system in systems) == wanted)
    if name in SETTING_CONDITIONS:
        values = {match[1]: match[2] for match in re.finditer(rf'(\w+)\s*=\s*{STRING}', arguments)}
        wanted, kind = SETTING_CONDITIONS[name]
        try:
            pattern = re.compile(values['matches'].replace('\\\\', '\\'))
            setting = values['named']
        except (KeyError, re.error):
            return undecidable(name)
        return setting_condition(kind, setting, lambda value: (
            value is not None and pattern.fullmatch(value) is not None) == wanted, wanted)
    if re.match(r'(?:Enabled|Disabled)(?:If|On|For)', name):
        return undecidable(name)
    return None


def assumption_conditions(source, element):
    """Conditions on properties and variables that `assumeTrue`/`assumeFalse` states in a body."""
    for match in ASSUMPTION.finditer(source.code, *element.body):
        start, end = match.end(), source.closing[match.end() - 1]
        for setting in SETTING.finditer(source.code, start, end):
            condition = assumed_setting(source, setting, start, end, match[1] == 'True')
            if condition:
                yield condition


def assumed_setting(source, setting, start, end, positive):
    """The condition one property or variable access inside an assumption states, if any."""
    call_end = source.closing[source.code.find('(', setting.start())]
    kind = 'variable' if setting[1] == 'System.getenv' else 'property'
    arguments = source.plain[setting.end():call_end]
    name = setting_name(source, arguments)
    if name is None:
        return Condition(f'conditional on {setting[1]}({arguments.strip()})')
    if kind == 'property' and JVM_PROPERTY.match(name):
        return None
    before, after = source.plain[start:setting.start()], source.plain[call_end + 1:end]
    depth, joined = assumption_nesting(source, start, end, setting.start())
    shape = None if joined else assumed_shape(setting[1], before, after, depth)
    if shape is None:
        return Condition('cannot read the assumption '
                         + ' '.join(source.plain[start:end].split()))
    negations, expected, folded = shape
    fallback = re.search(rf',\s*{STRING}\s*$', arguments)
    if negations % 2:
        positive = not positive

    def accepts(value):
        value = fallback[1] if value is None and fallback else value
        if folded and value is not None:
            value = value.lower()
        return (value is not None if expected is None else value == expected) == positive

    return setting_condition(kind, name, accepts, positive)


def assumption_nesting(source, start, end, offset):
    """How many brackets of the condition enclose `offset`, and whether `||` or `?` joins it.

    Read from `source.code`, where a literal holds no operator, so an assumption's message says
    nothing about how its condition is built; the message itself ends the reading at its comma.
    """
    depth = sum(offset < source.closing.get(opening, 0) for opening in range(start, offset))
    top, index = [], start
    while index < end and source.code[index] != ',':
        closing = source.closing.get(index)
        if closing is None:
            top.append(source.code[index])
            index += 1
        else:
            index = closing + 1
    text = ''.join(top)
    return depth, '||' in text or '?' in text


def assumed_shape(getter, before, after, depth):
    """`(negations, expected, folded)` of the spelling around one access, or None for any other.

    `expected` is the value the access must hold for the assumption to hold, or None for any
    value at all; `folded` compares it without case. CONV-403 names the spellings that are read:
    every other one is refused rather than guessed, because a guess can read it inverted. A
    spelling stands at the top level of the condition, in no brackets but the one it opens itself.
    """
    if getter == 'Boolean.getBoolean':
        alone = depth == 0 and ALONE.search(before)
        return (alone[1].count('!'), 'true', True) if alone and ALONE_ENDS.match(after) else None
    closed = depth == 1 and CLOSED.match(after)
    compared = COMPARED_FIRST.search(before)
    if compared and closed:
        return (compared[1].count('!'),
                compared[2].lower() if compared[3] else compared[2], compared[3] is not None)
    parsed = PARSED.search(before)
    if parsed and closed:
        return parsed[1].count('!'), 'true', True
    alone = depth == 0 and ALONE.search(before)
    if alone:
        compared = COMPARED_LAST.match(after)
        if compared:
            return (alone[1].count('!'),
                    compared[2].lower() if compared[1] else compared[2], compared[1] is not None)
        absence = NULL_TEST.match(after)
        if absence:
            return int(absence[1] == '='), None, False
    return None


def setting_name(source, arguments):
    """The name an access reads: a literal, or a constant of the same file; None if neither."""
    literal = re.match(STRING, arguments)
    if literal:
        return literal[1]
    constant = re.match(r'(?:\w+\.)*(\w+)\s*(?:,|$)', arguments)
    value = constant and re.search(rf'\b{constant[1]}\s*=\s*{STRING}', source.plain)
    return value[1] if value else None


class JvmSources:
    """Java and Kotlin files, parsed on demand, with the test types that other files declare."""

    def __init__(self, repository):
        self.repository = repository
        self.parsed = {}
        self.by_stem = defaultdict(list)
        for path in repository.with_suffix('.java', '.kt'):
            if is_jvm_test(path) and not path.startswith(FIXTURES):
                self.by_stem[posixpath.splitext(posixpath.basename(path))[0]].append(path)

    def source(self, path):
        if path not in self.parsed:
            self.parsed[path] = JvmSource(path, self.repository.read(path))
        return self.parsed[path]

    def find_type(self, name, source):
        """`(source, type)` of a type named in `source`: from the same file, else from the file
        of that name that shares the longest path with it."""
        candidates = [source.path] + sorted(
            self.by_stem[name],
            key=lambda path: (-len(posixpath.commonpath([path, source.path])), path))
        for path in candidates:
            for element in self.source(path).types:
                if element.name == name:
                    return self.source(path), element
        return None, None

    def ancestry(self, seeds):
        """`seeds` and the supertypes above them, each type once."""
        pending, seen = list(seeds), []
        while pending:
            owner, part = pending.pop(0)
            if any(part is known for _, known in seen):
                continue
            seen.append((owner, part))
            pending.extend((found, parent) for found, parent in (
                self.find_type(name, owner) for name in part.supertypes) if parent is not None)
        return seen

    def lineage(self, source, element):
        """The types around `element`, itself included if one, and all their supertypes."""
        return self.ancestry((source, part) for part in element.chain() if part.kind == 'type')

    def annotations(self, source, element):
        """`(annotation, annotation of the repository it came through)`, compositions resolved."""
        pending = [(annotation, None, source) for annotation in element.annotations]
        seen = set()
        while pending:
            annotation, through, owner = pending.pop(0)
            yield annotation, through, owner
            if annotation.name in seen:
                continue
            seen.add(annotation.name)
            found, declared = self.find_type(annotation.name, owner)
            if declared is not None:
                pending.extend((nested, annotation.name, found) for nested in declared.annotations)

    def tags_and_conditions(self, source, element):
        """What decides whether a test runs: its own marks and those of its types."""
        tags, conditions = set(), []
        types = self.lineage(source, element)
        methods = [(source, element)] if element.kind == 'method' else []
        for owner, carrier in methods + types:
            for annotation, through, declared_in in self.annotations(owner, carrier):
                if annotation.name == 'Tag':
                    tags.update(re.findall(STRING, annotation.arguments or ''))
                conditions.append(self.condition_of(annotation, through, declared_in))
        set_up = [(owner, method) for owner, carrier in types for method in owner.methods
                  if method.owner is carrier and self.marked(owner, method, SET_UP_ANNOTATIONS)]
        for owner, method in methods + set_up:
            conditions.extend(assumption_conditions(owner, method))
        return tags, [condition for condition in conditions if condition]

    def condition_of(self, annotation, through, source):
        if annotation.name == 'ExtendWith' and self.adds_condition(annotation, source):
            return undecidable(through or annotation.name)
        return annotation_condition(annotation)

    def adds_condition(self, annotation, source):
        for name in re.findall(r'([\w$]+)(?:\.class\b|::class\b)', annotation.arguments or ''):
            _, declared = self.find_type(name, source)
            if declared is not None and 'ExecutionCondition' in declared.supertypes:
                return True
        return False

    def marked(self, source, element, names):
        """Whether `element` carries one of `names`, compositions resolved as for a condition."""
        return any(annotation.name in names
                   for annotation, _, _ in self.annotations(source, element))

    def tests_of(self, source, element):
        """`(source, method)` of the tests an annotated element covers, inherited ones included."""
        if element.kind == 'method':
            runs = (any(part.kind == 'type' for part in element.chain())
                    and self.marked(source, element, TEST_ANNOTATIONS))
            return [(source, element)] if runs else []
        found = [(source, method) for method in source.methods
                 if any(part is element for part in method.chain())
                 and self.marked(source, method, TEST_ANNOTATIONS)]
        for owner, parent in self.ancestry([(source, element)]):
            if parent is not element:
                found += [(owner, method) for method in owner.methods
                          if method.owner is parent
                          and self.marked(owner, method, TEST_ANNOTATIONS)]
        return found


# --- classification --------------------------------------------------------------------------

class Classifier:
    """Which lanes run a mapped test (CONV-403)."""

    def __init__(self, repository, sources):
        self.sources = sources
        self.modules = read_modules(repository)
        self.lanes = read_lanes(repository)

    def module_of(self, path):
        return next((module for module in self.modules.values()
                     if path.startswith(module.directory + '/src/')), None)

    def classify(self, mapping):
        """`(class, reason)` of the best test a mapping covers."""
        source, element = mapping.source, mapping.element
        if isinstance(source, PythonSource):
            return self.classify_python(source, element)
        return min((self.classify_test(source, element, *test)
                    for test in self.sources.tests_of(source, element)),
                   key=lambda verdict: RANK[verdict[0]])

    def traits(self, source, element, declared_in, method):
        """Tags, conditions and filter names of one test, as `element`'s type runs it."""
        tags, conditions = self.sources.tags_and_conditions(declared_in, method)
        runner = declared_in, method.owner
        if declared_in is not source or element.kind == 'type' and not any(
                part is element for part in method.chain()):
            inherited = self.sources.tags_and_conditions(source, element)
            tags, conditions, runner = tags | inherited[0], conditions + inherited[1], (source, element)
        name = runner[0].binary_name(runner[1])
        return tags, conditions, Candidate(name, method.name)

    def classify_test(self, source, element, declared_in, method):
        module = self.module_of(source.path)
        traits = self.traits(source, element, declared_in, method)
        verdicts = ((lane, self.refusal(module, run, *traits))
                    for lane in sorted(self.lanes, key=lambda lane: not lane.default)
                    for run in (lane.gradle if module else ()))
        opt_in, reasons = [], []
        for lane, reason in verdicts:
            if reason is None and lane.default:
                return DEFAULT_LANE, lane.label  # default lanes come first: nothing can be better
            (opt_in if reason is None else reasons).append(lane.label if reason is None else reason)
        if opt_in:
            return OPT_IN, ', '.join(dict.fromkeys(opt_in))
        return NOT_RUN, next(filter(None, reasons), 'no lane runs its test task')

    @staticmethod
    def refusal(module, run, tags, conditions, candidate):
        """None when the run executes the test, '' when it does not select it, else the reason."""
        if run.tests and not any(candidate.matches(pattern) for pattern in run.tests):
            return ''
        tasks = [task for task in sorted(run.tasks_of(module))
                 if module.selects(task, candidate, tags, run.project_properties)]
        reason = ''
        for task in tasks:
            fork = Fork({**module.defaults(task), **run.properties}, run.environment, run.system)
            failed = next((condition for condition in conditions if not condition.holds(fork)), None)
            if failed is None:
                return None
            reason = reason or failed.reason
        return reason

    def runs_in_standard_task(self, mapping):
        """Whether the module's own `test` task runs one of the mapping's tests as it is."""
        module = self.module_of(mapping.source.path)
        fork = Fork(module.defaults('test'), {}, 'LINUX')
        for test in self.sources.tests_of(mapping.source, mapping.element):
            tags, conditions, candidate = self.traits(mapping.source, mapping.element, *test)
            if (module.selects('test', candidate, tags, set())
                    and all(condition.holds(fork) for condition in conditions)):
                return True
        return False

    def classify_python(self, source, element):
        methods = [other for other in source.elements
                   if other.kind == 'method' and source.is_test(other) and other.owner is element]
        reasons = [self.python_skip(method) for method in methods or [element]]
        if all(reasons):
            return NOT_RUN, reasons[0]
        directory, name = posixpath.split(source.path)
        found = [lane for lane in self.lanes if any(
            (directory or '.') == start and fnmatchcase(name, pattern)
            for start, pattern in lane.discoveries)]
        labels = {default: list(dict.fromkeys(lane.label for lane in found if lane.default == default))
                  for default in (True, False)}
        if labels[True]:
            return DEFAULT_LANE, labels[True][0]
        if labels[False]:
            return OPT_IN, ', '.join(labels[False])
        return NOT_RUN, 'no lane discovers its file'

    @staticmethod
    def python_skip(element):
        for part in element.chain():
            for decorator in part.annotations:
                if decorator == 'skip':
                    return 'disabled'
                if decorator in ('skipIf', 'skipUnless'):
                    return f'conditional on {decorator}'
        return None


# --- waivers ---------------------------------------------------------------------------------

@dataclass
class Waivers:
    issues: dict = field(default_factory=dict)
    closed: bool = False


def parse_waivers(text):
    """`(waivers, problems)` of a waiver file; a problem is `(ID to locate, message)`."""
    document = load_yaml(WAIVERS_FILE, text, yaml.SafeLoader)
    if not isinstance(document, dict) or document.keys() != {'schema', 'backlog', 'waivers'}:
        return Waivers(), [('', 'needs exactly the keys schema, backlog and waivers')]
    problems = []
    if type(document['schema']) is not int or document['schema'] != 1:
        problems.append(('', 'schema must be 1'))
    if document['backlog'] not in ('open', 'closed'):
        problems.append(('', 'backlog must be open or closed'))
    waivers = Waivers(closed=document['backlog'] == 'closed')
    if not isinstance(document['waivers'], list):
        return waivers, problems + [('', 'waivers must be a list')]
    for entry in document['waivers']:
        if not isinstance(entry, dict) or entry.keys() != {'id', 'issue'}:
            problems.append(('', f'an entry needs exactly the fields id and issue: {entry!r}'))
            continue
        name, issue = str(entry['id']), entry['issue']
        if not isinstance(issue, str) or not ISSUE.fullmatch(issue):
            problems.append((name, f'{name} must link the issue of this repository that closes it'))
        elif name in waivers.issues:
            problems.append((name, f'{name} is waived twice'))
        else:
            waivers.issues[name] = issue
    return waivers, problems


def waiver_findings(text, base_text, specification, mapped):
    """`(waivers, defects)`: what the file says and every rule of CONV-404 it breaks."""
    if text is None:
        return Waivers(), [Defect(WAIVERS_FILE, 1, 'invalid-waiver', 'the file does not exist')]
    waivers, problems = parse_waivers(text)
    for name in waivers.issues:
        requirement = specification.requirements.get(name)
        if requirement is None or requirement.level != 'MUST':
            problems.append((name, f'{name} is not a requirement of level MUST'))
        elif name in mapped:
            problems.append((name, f'{name} has a mapped test; delete its waiver'))

    def defect(rule, name, message):
        offset = text.find(name) if name else 0
        return Defect(WAIVERS_FILE, line_of(text, max(offset, 0)), rule, message)

    defects = [defect('invalid-waiver', name, message) for name, message in problems]
    base = parse_waivers(base_text)[0] if base_text is not None else Waivers()
    if base.closed:
        defects.extend(defect('added-waiver', name, f'{name} is new, and the file may only shrink')
                       for name in waivers.issues if name not in base.issues)
        if not waivers.closed:
            defects.append(defect('added-waiver', 'backlog', 'a closed backlog cannot be reopened'))
    return waivers, defects


# --- the report ------------------------------------------------------------------------------

def requirement_sources(specification, references):
    """The files that belong to each requirement: `{path: {ID: reason}}`, directories included."""
    owners = defaultdict(dict)
    for requirement in specification.requirements.values():
        for path in requirement.code_paths():
            owners[path].setdefault(requirement.id, f'its Code field links {path}')
    for name, path, _ in references.tags:
        if name in specification.requirements:
            owners[path].setdefault(name, f'{path} names it')
    return owners


def requirements_of(path, owners):
    """`{ID: reason}` of the requirements a file belongs to, by itself or by its directory."""
    found = {}
    while path:
        for name, reason in owners.get(path, {}).items():
            found.setdefault(name, reason)
        path = posixpath.dirname(path)
    return found


def touched_requirements(repository, commit, specification, references):
    """Requirements the change since `commit` concerns, with every reason."""
    owners = requirement_sources(specification, references)
    reasons = defaultdict(dict)  # an ordered set per requirement
    for path in repository.changed(commit):
        for name, reason in requirements_of(path, owners).items():
            reasons[name][f'{path} changed; {reason}'] = True
        for mapping in references.mappings:
            if mapping.source.path == path and mapping.requirement in specification.requirements:
                reasons[mapping.requirement][f'{path} changed; {mapping.name} verifies it'] = True
        for name in edited_requirements(repository, commit, path, specification):
            reasons[name][f'its text changed in {path}'] = True
    return [{'id': name, 'reasons': list(found)} for name, found in sorted(reasons.items())]


def edited_requirements(repository, commit, path, specification):
    """Requirements of the chapter `path` that are new or worded otherwise than at `commit`."""
    def content(requirement):
        return requirement.title, requirement.fields, requirement.text

    if not CHAPTER_FILE.fullmatch(path):
        return []
    former = parse_chapter(path, repository.read_at(commit, path) or '')[0]
    before = {requirement.id: content(requirement) for requirement in former}
    return [requirement.id for requirement in specification.requirements.values()
            if requirement.file == path and before.get(requirement.id) != content(requirement)]


def analyze(root, base=None):
    """The whole report as data. `base` is a full commit ID the change is judged against."""
    repository = Repository(root)
    commit = merge_base(root, base) if base is not None else None
    specification = read_specification(repository)
    sources = JvmSources(repository)
    references = scan_references(repository, sources)
    classifier = Classifier(repository, sources)
    tests = defaultdict(list)
    for mapping in references.mappings:
        lane_class, reason = classifier.classify(mapping)
        tests[mapping.requirement].append({
            'name': mapping.name, 'file': mapping.source.path, 'line': mapping.line,
            'kind': mapping.kind, 'class': lane_class, 'reason': reason})
    text = repository.read(WAIVERS_FILE) if WAIVERS_FILE in repository.files else None
    waivers, waiver_defects = waiver_findings(
        text, repository.read_at(commit, WAIVERS_FILE) if commit else None, specification, tests)
    records = [requirement_record(requirement, tests[name], waivers.issues.get(name))
               for name, requirement in sorted(specification.requirements.items())]
    defects = [*specification.defects, *references.defects,
               *reference_findings(specification, references),
               *document_findings(repository, specification), *waiver_defects,
               *(Defect(record['file'], record['line'], 'unsupported-claim',
                        f"{record['id']} claims enforced, and no test in a default lane verifies it")
                 for record in records
                 if record['status'] == 'enforced' and record['coverage'] != DEFAULT_LANE)]
    touched = (touched_requirements(repository, commit, specification, references)
               if commit else [])
    return {'requirements': records, 'defects': [vars(defect) for defect in sorted(set(defects))],
            'touched': touched, 'backlog_closed': waivers.closed}


def requirement_record(requirement, tests, issue):
    tests = sorted(tests, key=lambda test: (test['file'], test['line']))
    coverage = (UNMAPPED if not tests else
                DEFAULT_LANE if any(test['class'] == DEFAULT_LANE for test in tests) else PARTIAL)
    return {'id': requirement.id, 'title': requirement.title, 'file': requirement.file,
            'line': requirement.line, 'level': requirement.level, 'status': requirement.status,
            'text': requirement.text, 'coverage': coverage, 'tests': tests, 'waiver': issue}


def unmapped(report):
    return [record for record in report['requirements']
            if record['coverage'] == UNMAPPED and record['level'] == 'MUST']


def partial(report):
    return [record for record in report['requirements'] if record['coverage'] == PARTIAL]


def describe_partial(record):
    return '; '.join(f"{test['name']}: {test['class']}: {test['reason']}" for test in record['tests'])


def describe_unmapped(record):
    waived = f"; waived by {record['waiver']}" if record['waiver'] else ''
    return f'MUST without a mapped test{waived}'


def blocking_reasons(report):
    """What fails a blocking check beside the defects (CONV-405)."""
    reasons = [f"{record['id']} is an unmapped MUST without a waiver"
               for record in unmapped(report) if not record['waiver']]
    if not report['backlog_closed']:
        reasons.append(f'the backlog of {WAIVERS_FILE} is open')
    return reasons


def format_lines(report, blocking):
    """The report as one line per finding, for a terminal or a log."""
    lines = [f"defect: {defect['file']}:{defect['line']}: {defect['rule']}: {defect['message']}"
             for defect in report['defects']]
    lines += [f"partial: {record['id']} ({record['file']}): {describe_partial(record)}"
              for record in partial(report)]
    lines += [f"unmapped: {record['id']} ({record['file']}): {describe_unmapped(record)}"
              for record in unmapped(report)]
    lines += [f"touched: {entry['id']}: {'; '.join(entry['reasons'])}" for entry in report['touched']]
    if blocking:
        lines += [f'blocking: {reason}' for reason in blocking_reasons(report)]
    return lines + [headline(report)]


def headline(report):
    total = len(report['requirements'])
    default = sum(record['coverage'] == DEFAULT_LANE for record in report['requirements'])
    return (f"{total} requirements: {default} with a test in a default lane, "
            f"{len(partial(report))} partial, {len(unmapped(report))} unmapped MUSTs; "
            f"{len(report['defects'])} defects")


def format_report(report, limit=None):
    """The report as Markdown. With a byte limit, it says how many touched texts it leaves out."""
    lines = ['# Specification traceability', '', html.escape(headline(report)) + '.', '',
             'Read from sources, never from test results: a test in a default lane is not proof '
             'that it passed (CONV-402).', '']
    sections = (
        ('Defects', [f"`{defect['file']}:{defect['line']}` {defect['rule']}: {defect['message']}"
                     for defect in report['defects']]),
        ('Partial: no default lane runs a test of these',
         [f"{record['id']}: {describe_partial(record)}" for record in partial(report)]),
        ('Unmapped MUSTs', [f"{record['id']} ({record['title']}): {describe_unmapped(record)}"
                            for record in unmapped(report)]))
    for title, entries in sections:
        lines += [f'## {title}', '']
        lines += ['- ' + html.escape(entry, quote=False) for entry in entries] or ['None.']
        lines.append('')
    text = '\n'.join(lines)
    if not report['touched']:
        return text
    text += '\n## Requirements this change touches\n\n'
    records = {record['id']: record for record in report['requirements']}
    size, left_out = len(text.encode()), 0
    for entry in report['touched']:
        record = records[entry['id']]
        block = '\n'.join([
            f"<details><summary>{record['id']} — {html.escape(record['title'])} "
            f"({html.escape(record['level'])}, {html.escape(record['status'])}, "
            f"{record['coverage']})</summary>", '',
            *('- ' + html.escape(reason, quote=False) for reason in entry['reasons']), '',
            record['text'], '', '</details>', '', ''])
        size += len(block.encode())
        if limit is not None and size > limit:
            left_out += 1
        else:
            text += block
    if left_out:
        text += (f'{left_out} touched requirements are not shown here; '
                 'report.md in the job artifact holds all of them.\n')
    return text


def github_annotation(defect):
    """A GitHub workflow command that marks the defect on its file."""
    def escape(value, characters):
        return ''.join(f'%{ord(character):02X}' if character in characters else character
                       for character in value)
    return (f"::error file={escape(defect['file'], '%:,' + chr(13) + chr(10))},"
            f"line={defect['line']}::{defect['rule']}: "
            + escape(defect['message'], '%' + chr(13) + chr(10)))


# --- commands --------------------------------------------------------------------------------

def check(root, base, blocking, output, annotate):
    report = analyze(root, base)
    lines = format_lines(report, blocking)
    if annotate:
        lines += [github_annotation(defect) for defect in report['defects']]
    print('\n'.join(lines))
    if output is not None:
        output.mkdir(parents=True, exist_ok=True)
        (output / 'report.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
        (output / 'report.md').write_text(format_report(report), encoding='utf-8')
        (output / 'summary.md').write_text(format_report(report, SUMMARY_LIMIT), encoding='utf-8')
    return int(bool(report['defects']) or blocking and bool(blocking_reasons(report)))


def load_pr_mutation():
    """The mutation lane's own reader of the classes a source declares."""
    spec = importlib.util.spec_from_file_location('pr_mutation', PR_MUTATION)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def requirement_tests(root, base):
    """`{main class: [test classes]}` for the main sources changed since `base` (CONV-406)."""
    repository = Repository(root)
    commit = merge_base(root, base)
    specification = read_specification(repository)
    sources = JvmSources(repository)
    references = scan_references(repository, sources)
    classifier = Classifier(repository, sources)
    owners = requirement_sources(specification, references)
    consumer = load_pr_mutation()
    exact = consumer.TOP_LEVEL_NAME.fullmatch
    selected = {}
    for path in repository.changed(commit):
        module = classifier.module_of(path)
        if (module is None or path not in repository.files or not path.endswith(('.java', '.kt'))
                or not path.startswith(f'{module.directory}/src/main/')):
            continue
        names = requirements_of(path, owners)
        tests = sorted({name for name in (
                            Candidate(mapping.source.binary_name(mapping.element), '').top_level
                            for mapping in references.mappings
                            if mapping.requirement in names
                            and not isinstance(mapping.source, PythonSource)
                            and classifier.module_of(mapping.source.path) is module
                            and classifier.runs_in_standard_task(mapping))
                        if exact(name)})
        if tests:
            classes = consumer.source_classes(repository.root / path, file_facade=True)
            selected.update(dict.fromkeys([name for name in classes if exact(name)], tests))
    return dict(sorted(selected.items()))


def select(root, base, output):
    selected = requirement_tests(root, base)
    output.write_text(json.dumps(selected, indent=2) + '\n', encoding='utf-8')
    for name, tests in selected.items():
        print(f"{name}: {', '.join(tests)}")
    print(f'{len(selected)} changed main classes have requirement-derived tests')
    return 0


def main(arguments=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest='command', required=True)
    checking = commands.add_parser('check', help='report the traceability of the specification')
    checking.add_argument('--base-sha', help='judge the change since this full commit ID')
    checking.add_argument('--blocking', action='store_true',
                          help='also fail on an unmapped MUST without a waiver')
    checking.add_argument('--output', type=Path, help='directory for report.json and the summaries')
    checking.add_argument('--annotate', action='store_true', help='print GitHub annotations')
    selecting = commands.add_parser('select', help='derive tests for the PR mutation lane')
    selecting.add_argument('--base-sha', required=True)
    selecting.add_argument('--output', type=Path, required=True)
    for command in (checking, selecting):
        command.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[2])
    options = parser.parse_args(arguments)
    try:
        if options.command == 'select':
            return select(options.root, options.base_sha, options.output)
        return check(options.root, options.base_sha, options.blocking, options.output,
                     options.annotate)
    except TraceError as error:
        print(f'spec_trace.py: {error}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
