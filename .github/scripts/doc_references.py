#!/usr/bin/env python3
"""Refuse references in the documents that rot or lead nowhere.

    doc_references.py check [--root DIRECTORY]
        Report code cited by line number, cited symbols that do not exist and dead links. Exit 1 on
        a fault, 2 on input that cannot be judged.

The requirements are CONV-106 and CONV-107 in spec/CONV-conventions.md; the tests in
`tests/test_doc_references.py` are derived from them. Needs git and the PyYAML that spec_trace.py
imports; it never builds or runs the code it reads.
"""

from __future__ import annotations

import argparse
import bisect
import posixpath
import re
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPOSITORY / 'spec' / 'tools'))
import spec_trace  # noqa: E402  the reader of Markdown, Java and the repository's file list

LESSONS = 'docs/lessons.d'
COLLECTED = {'changelog.d': 'CHANGELOG.md', LESSONS: 'docs/LESSONS.md'}

# A code span may wrap, but not into another block: a list item, a table row, a heading, a quote.
SPAN = re.compile(r'`+((?:[^`\n]|\n(?!\s*(?:\n|[|#>]|[-*+] |\d+\. )))+)`+')
SOURCE_NAME = r'[\w./$-]*\w\.(?:java|kts?|py|gradle|c|h|sh|js|ts)'
NUMBERS = r'~?L?\d+(?:\s*[-–]\s*:?L?\d+)?'
LINE_REFERENCE = re.compile(rf'{SOURCE_NAME}(?::{NUMBERS}|#L\d+(?:-L?\d+)?|`?,?\s+\(?lines?\s+{NUMBERS})')
COMMIT_LINK = re.compile(r'https://github\.com/[\w./-]+/blob/[0-9a-f]{40}/[^\s)>]*')
# A link into a section leads the reader away; it does not name the file the text goes on about.
SECTION_LINK = re.compile(r'\[[^][]*\]\([^)\s]*#[^)\s]*\)')
CONTINUED_LINE = re.compile(rf':{NUMBERS}')
# A member is told from a host or a key by its camel case or its parentheses.
MEMBER_LINE = re.compile(rf'(?:[\w$]+\.)*(?:\w*[a-z]\w*[A-Z]\w*|\w+\([^)]*\)):{NUMBERS}')

PLACEHOLDER = 'File.java'
ALIAS = re.compile(r'(?m)^[ \t]*\|\s*`([\w./-]+)`\s*\|\s*`([\w./-]+)`\s*\|')
MEMBER = re.compile(r'([\w./$-]*)#([A-Za-z_$][\w$]*)(\([^)]*\))?')
JAVA_FILE = re.compile(r'[\w./$-]*\w\.java')

NO_CODE = re.compile(r'[^\n]')
ANNOTATION = re.compile(r'@(?!interface\b)[\w$.]+(?:\s*\([^)]*\))?')
LAST_NAME = re.compile(r'([\w$]+)[\s\[\]]*$')


def without_generics(text):
    """`text` without its type arguments, nested ones included."""
    while (shorter := re.sub(r'<[^<>]*>', '', text)) != text:
        text = shorter
    return text


def parameter_type(parameter):
    """The simple type of a declared `final Map<K, V> map` or a cited `Map<K, V>`."""
    words = [word for word in re.sub(r'\s*\.\.\.', '[] ', parameter).split() if word != 'final']
    return words[0] if words else ''


def parameter_types(text):
    return tuple(map(parameter_type, without_generics(re.sub(ANNOTATION, '', text)).split(',')))


class JavaMembers:
    """The names one Java file declares; `names` maps each to the parameter lists it takes."""

    def __init__(self, path, text):
        self.source = spec_trace.JvmSource(path, text)
        self.names = {}
        for element in self.source.types:
            self.add(element.name)
            self.read_body(element)

    def add(self, name, parameters=None):
        overloads = self.names.setdefault(name, [])
        if parameters is not None:
            overloads.append(parameters)

    def has(self, name, signature):
        if signature is None:
            return name in self.names
        return parameter_types(signature[1:-1]) in self.names.get(name, ())

    def read_body(self, element):
        code, (start, end) = self.source.code, element.body
        # The keyword before a type's name says what its header and its first statement hold.
        header = code[element.offset:start]
        if header.startswith('record'):
            for parameter in without_generics(re.sub(ANNOTATION, '', header.partition('(')[2]
                                                     .rpartition(')')[0])).split(','):
                self.add_last_name(parameter)
        statements = self.statements(start + 1, end, header.startswith('enum'))
        for statement in statements:
            self.read_statement(*statement)

    def statements(self, index, end, constants):
        """`(start, end)` of every declaration of a body, the blocks behind them left out."""
        code, closing, start = self.source.code, self.source.closing, index
        assigned = False
        while index < end:
            character = code[index]
            if character == '{' and not assigned and not constants:
                yield start, index, False
                index = start = closing[index] + 1
                continue
            if character in '({[':
                index = closing[index]
            elif character == '=':
                assigned = True
            elif character == ';':
                yield start, index, constants
                start, assigned, constants = index + 1, False, False
            index += 1
        if constants:
            yield start, end, True

    def flat(self, start, end):
        """The code of a statement with the contents of its brackets blanked."""
        code, parts = self.source.code, []
        while start < end:
            parts.append(code[start])
            if code[start] in '({[':
                close = self.source.closing[start]
                parts.append(NO_CODE.sub(' ', code[start + 1:close]) + code[close])
                start = close
            start += 1
        return ''.join(parts)

    def read_statement(self, start, end, constants):
        flat = self.flat(start, end)
        plain = ANNOTATION.sub(lambda match: NO_CODE.sub(' ', match[0]), flat)
        if constants:
            for constant in plain.split(','):
                if name := re.match(r'\s*([\w$]+)', constant):
                    self.add(name[1])
            for body in re.finditer(r'\{', plain):
                opening = start + body.start()
                for statement in self.statements(opening + 1, self.source.closing[opening], False):
                    self.read_statement(*statement)
            return
        declaration = plain.partition('=')[0]
        if '(' in declaration:
            opening = declaration.index('(')
            close = self.source.closing[start + opening]
            name = LAST_NAME.search(declaration[:opening])
            if name:
                self.add(name[1], parameter_types(self.source.code[start + opening + 1:close]))
        elif not spec_trace.JAVA_TYPE.search(declaration) and declaration.strip() != 'static':
            for declarator in without_generics(plain).split(','):
                self.add_last_name(declarator.partition('=')[0])

    def add_last_name(self, text):
        if name := LAST_NAME.search(text):
            self.add(name[1])


class Documents:
    """The documents of a repository and what they refer to."""

    def __init__(self, root):
        self.repository = spec_trace.Repository(root)
        self.java = self.repository.with_suffix('.java')
        self.members, self.anchors = {}, {}
        self.paths = [path for path in self.repository.with_suffix('.md') if is_covered(path)]
        for directory, target in COLLECTED.items():
            fragments = [path for path in self.paths if collected_into(path) == target]
            if fragments and target in self.repository.files:
                self.anchors[target] = set().union(*(spec_trace.anchors(self.repository.read(path))
                                                     for path in (target, *fragments)))

    def faults(self):
        for path in self.paths:
            text = prose(self.repository.read(path))
            aliases = dict(match.groups() for match in ALIAS.finditer(text))
            yield from sorted([*line_references(path, text, aliases),
                               *symbol_references(self, path, text, aliases),
                               *dead_links(self, path, text)], key=lambda found: found.line)

    def resolve(self, cited, aliases):
        """The Java files a cited path can mean."""
        for alias, target in aliases.items():
            if cited == alias or (alias.endswith('/') and cited.startswith(alias)):
                cited = target + cited[len(alias):]
                break
        if cited in self.repository.files:
            return [cited]
        return [path for path in self.java if path.endswith('/' + cited)]

    def members_of(self, path):
        if path not in self.members:
            self.members[path] = JavaMembers(path, self.repository.read(path))
        return self.members[path]


def is_covered(path):
    directory = posixpath.dirname(path)
    return (not directory or path.startswith(('docs/', 'spec/', 'changelog.d/'))) \
        and not path.startswith(spec_trace.FIXTURES)


def collected_into(path):
    """The document that a release collects a fragment into, else None."""
    directory, name = posixpath.split(path)
    return COLLECTED.get(directory) if name != 'README.md' else None


def fault(path, text, offset, rule, message):
    return spec_trace.Defect(path, spec_trace.line_of(text, offset), rule, ' '.join(message.split()))


def prose(text):
    """`text` with everything in fenced blocks blanked; the lines keep their numbers."""
    lines = [''] * (text.count('\n') + 1)
    for number, line in spec_trace.prose_lines(text):
        lines[number - 1] = line
    return '\n'.join(lines)


def line_references(path, text, aliases):
    """CONV-106 clause 2: code cited by line number."""
    text = COMMIT_LINK.sub('', text)  # never holds a line break, so the lines keep their numbers
    files = '|'.join(re.escape(alias) for alias in aliases if not alias.endswith('/'))
    named = re.compile(rf'(?P<source>{SOURCE_NAME}\b{f"|`(?:{files})(?=[:#`])" if files else ""})|\.(?:md|hpp)\b')
    alias_line = re.compile(f'(?:{files or "(?!)"}):{NUMBERS}')
    found = {match.start(): match[0] for match in LINE_REFERENCE.finditer(text)}
    unlinked = SECTION_LINK.sub(lambda match: ' ' * len(match[0]), text)
    names = [(match.start(), match['source']) for match in named.finditer(unlinked)]
    for span in SPAN.finditer(text):
        if CONTINUED_LINE.fullmatch(span[1]):
            before = bisect.bisect_left(names, (span.start(),))
            refused = before and names[before - 1][1]
        else:
            refused = MEMBER_LINE.fullmatch(span[1]) or alias_line.fullmatch(span[1])
        if refused:
            found[span.start()] = span[1]
    for start, reference in sorted(found.items()):
        yield fault(path, text, start, 'line-reference',
                    f'{reference} drifts; cite the symbol, as in `File.java#member`')


def symbol_references(documents, path, text, aliases):
    """CONV-106 clause 3: cited symbols that do not exist."""
    last = PLACEHOLDER  # the Java file a bare `#member` continues; the placeholder is never looked up
    for span in SPAN.finditer(text):
        cited = span[1]
        if JAVA_FILE.fullmatch(cited):
            last = cited
        match = MEMBER.fullmatch(cited)
        if not match:
            continue
        file, member, signature = match.groups()
        if file.endswith('.java') or file in aliases:
            last = file
        elif file:
            last = PLACEHOLDER
            continue
        if posixpath.basename(last) == PLACEHOLDER:
            continue
        files = documents.resolve(last, aliases)
        if not files:
            rule, problem = 'unknown-file', f'{last} is no Java file of the repository'
        elif len(files) > 1:
            rule, problem = 'ambiguous-file', f'{last} may be {" or ".join(files)}'
        elif not documents.members_of(files[0]).has(member, signature):
            rule = 'unknown-symbol'
            problem = f'{last}#{member}{signature or ""} is not declared in {files[0]}'
        else:
            continue
        yield fault(path, text, span.start(), rule, problem)


def dead_links(documents, path, text):
    """CONV-107: links to a file, a directory or a heading that does not exist."""
    base = collected_into(path) or path
    without_code = SPAN.sub(lambda match: NO_CODE.sub(' ', match[0]), text)
    for link in spec_trace.LINK.finditer(without_code):
        if problem := spec_trace.link_problem(documents.repository, base, link[1], documents.anchors):
            yield fault(path, text, link.start(), 'dead-link', problem)


def plural(count, noun):
    return f'{count} {noun}{"" if count == 1 else "s"}'


def check(root):
    documents = Documents(root)
    faults = list(documents.faults())
    for found in faults:
        print(f'{found.file}:{found.line}: {found.rule}: {found.message}')
    print(f'{plural(len(documents.paths), "document")}, {plural(len(faults), "fault")}')
    return 1 if faults else 0


def main(arguments=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest='command', required=True)
    command = commands.add_parser('check', help='report references that rot or lead nowhere')
    command.add_argument('--root', type=Path, default=REPOSITORY, help='the repository to read')
    options = parser.parse_args(arguments)
    try:
        return check(options.root)
    except spec_trace.TraceError as error:
        print(f'document references: {error}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
