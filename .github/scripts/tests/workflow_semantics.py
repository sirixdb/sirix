"""Normalize the workflow's shell command and Actions expression contracts."""
import re
import shlex


def commands(script):
    lexer = shlex.shlex(script.replace('\\\n', ''), posix=True, punctuation_chars=';&|\n')
    lexer.whitespace = ' \t\r'
    lexer.whitespace_split = True
    current = []
    for token in lexer:
        if token and all(char in ';&|\n' for char in token):
            if current:
                yield current
                current = []
        else:
            current.append(token)
    if current:
        yield current


def expression(condition):
    condition = condition.strip().removeprefix('${{').removesuffix('}}').strip()
    return re.findall(r"'[^']*'|!=|==|&&|\|\||[\w.*-]+|[^\s]", condition)
