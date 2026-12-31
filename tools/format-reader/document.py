"""The JSON or XML text of one revision, made from its records."""

from __future__ import annotations

import struct
from decimal import Decimal

from leaf import (ARRAY, ATTRIBUTE, BOOLEAN_VALUE, COMMENT, ELEMENT, FIELDS, INSTRUCTION, JSON_DOCUMENT, NAMED_ARRAY,
                  NAMED_BOOLEAN, NAMED_NULL, NAMED_NUMBER, NAMED_OBJECT, NAMED_STRING, NAMESPACE, NULL_VALUE,
                  NUMBER_VALUE, OBJECT, STRING_VALUE, TEXT, XML_DOCUMENT, record_fields, Record)
from wire import Cursor, require

DELETED = 5
OUTSIDE_NUMBER = 0x7F


def double_text(x: float, digits: str | None = None) -> str:
    """Java's text of a double: a decimal fraction from 10^-3 to 10^7, otherwise a power of ten."""
    text = digits or repr(x)
    if x == 0 or x != x or x in (float("inf"), float("-inf")):
        return {"inf": "Infinity", "-inf": "-Infinity", "nan": "NaN"}.get(repr(x), repr(x))
    d = Decimal(text)
    sign, figures, exponent = d.as_tuple()
    figures = "".join(map(str, figures)).rstrip("0") or "0"
    power = d.adjusted()
    if -3 <= power < 7:
        if power >= len(figures) - 1:
            body = figures.ljust(power + 1, "0") + ".0"
        elif power >= 0:
            body = figures[:power + 1] + "." + figures[power + 1:]
        else:
            body = "0." + "0" * (-power - 1) + figures
    else:
        body = f"{figures[0]}.{figures[1:] or '0'}E{power}"
    return "-" * sign + body


def float_text(x: float) -> str:
    for precision in range(1, 10):
        text = f"{x:.{precision}g}"
        if struct.unpack("<f", struct.pack("<f", float(text)))[0] == x:
            return double_text(x, text)
    return double_text(x)


def number_text(raw: bytes) -> str:
    """FMT-219."""
    c = Cursor(raw)
    tag = c.u8()
    if tag == 0:
        out = double_text(c.f64())
    elif tag == 1:
        out = float_text(struct.unpack("<f", c.take(4))[0])
    elif tag in (2, 3):
        out = str(c.svarint())
    elif tag == 4:
        out = str(int.from_bytes(c.take(c.uvarint()), "big", signed=True))
    else:
        require(tag == 5, f"unknown number tag {tag}")
        v = int.from_bytes(c.take(c.uvarint()), "big", signed=True)
        out = str(Decimal((v < 0, tuple(map(int, str(abs(v)))), -c.svarint())))
    c.finish("a number")
    return out


_JSON = {'"': '\\"', "\\": "\\\\", "\n": "\\n", "\r": "\\r", "\t": "\\t", "\b": "\\b", "\f": "\\f"}


def json_string(s: str) -> str:
    return '"' + "".join(_JSON.get(ch) or (f"\\u{ord(ch):04x}" if ord(ch) < 32 else ch) for ch in s) + '"'


class Document:
    """The records of one revision with the names they use."""

    def __init__(self, records: dict, names: dict, outside, symbols):
        self.nodes = records
        self.names = names
        self.outside = outside
        self.symbols = symbols

    def node(self, key: int) -> Record:
        require(key in self.nodes, f"node {key} is not there")
        record, place, leaf = self.nodes[key]
        if record is None:
            record = self._from_outside(key, place)
            self.nodes[key] = (record, place, leaf)
        return record

    def _from_outside(self, key: int, place: tuple) -> Record:
        """A record whose whole image lies on an overflow page: [kind:u8] and the fields one after the other."""
        raw = self.outside(place)
        record = Record(key, raw[0])
        record.raw = raw
        require(record.kind in (STRING_VALUE, TEXT, COMMENT, ATTRIBUTE, INSTRUCTION, NUMBER_VALUE),
                f"a record of kind {record.kind} on an overflow page")
        c = Cursor(raw, 1)
        for name in FIELDS[record.kind]:
            if name == "value":
                record.fields[name] = c.take(c.left())
            elif name != "descendants":
                start = c.i
                c.uvarint()
                record.fields[name] = record_fields(record.kind, key, name, raw[start:c.i])
        return record

    def content(self, key: int) -> bytes:
        """The text of a string, a text, a comment, an attribute or an instruction."""
        record = self.node(key)
        _, place, leaf = self.nodes[key]
        if record.elided is not None:
            raw, packed = record.elided[1]
        else:
            c = Cursor(record.fields["value"])
            form, length = c.u8(), c.svarint()
            require(form in (0, 1, 2), f"text form {form}")
            if form == 2:
                require(length == 0, "a text outside of its page that has a length")
                c.finish("a text outside of its page")
                require(place is not None, "a text outside of its page without a reference")
                c = Cursor(self.outside(place))
                raw, packed = c.take(c.left()), False
            else:
                raw, packed = c.take(length), form == 1
            c.finish("a text")
        if packed:
            raw = self.symbols(leaf).unpack(raw)
        return raw

    def children(self, key):
        while key is not None:
            node = self.node(key)
            require(node.kind != DELETED, f"node {key} is linked and removed")
            yield key, node
            key = node.fields.get("right")

    def number(self, key: int) -> str:
        record = self.node(key)
        if record.elided is not None:
            return str(record.elided[1])
        raw = record.fields["value"]
        if raw[0] == OUTSIDE_NUMBER:
            require(len(raw) == 1, "a number outside of its page with bytes")
            raw = self.outside(self.nodes[key][1])
        return number_text(raw)

    def boolean(self, key: int) -> str:
        record = self.node(key)
        v = record.elided[1] if record.elided is not None else record.fields["value"][0]
        require(v in (0, 1), f"a boolean of {v}")
        return "true" if v else "false"

    # Both writers use a list of open work instead of recursion: a document may be deeper than the stack.

    def json(self) -> str:
        root = self.node(0)
        require(root.kind == JSON_DOCUMENT, "a document that does not start with its root")
        first = root.fields["first"]
        out = []
        work = [(first, False, False)] if first is not None else []
        while work:
            key, comma, named = work.pop()
            if isinstance(key, str):
                out.append(key)
                continue
            node = self.node(key)
            require(node.kind != DELETED, f"node {key} is linked and removed")
            if comma:
                out.append(",")
            right = node.fields.get("right")
            if right is not None:
                work.append((right, True, named))
            kind = node.kind
            require((kind >= NAMED_BOOLEAN) == named, f"node {key} of kind {kind} in this place")
            if named:
                out.append(json_string(self.names[0][node.fields["name"]]) + ":")
            if kind in (OBJECT, NAMED_OBJECT, ARRAY, NAMED_ARRAY):
                is_object = kind in (OBJECT, NAMED_OBJECT)
                out.append("{" if is_object else "[")
                work.append(("}" if is_object else "]", False, False))
                if node.fields["first"] is not None:
                    work.append((node.fields["first"], False, is_object))
            elif kind in (STRING_VALUE, NAMED_STRING):
                out.append(json_string(self.content(key).decode()))
            elif kind in (NUMBER_VALUE, NAMED_NUMBER):
                out.append(self.number(key))
            elif kind in (BOOLEAN_VALUE, NAMED_BOOLEAN):
                out.append(self.boolean(key))
            else:
                require(kind in (NULL_VALUE, NAMED_NULL), f"node {key} of kind {kind} in a JSON document")
                out.append("null")
        return "".join(out)

    def _name(self, record: Record, dictionary: int) -> str:
        prefix, local = record.fields["prefix"], record.fields["local"]
        names = self.names[dictionary]
        name = "" if local == -1 else names[local]
        if prefix == -1:
            return name
        return names[prefix] + ":" + name if name else names[prefix]

    @staticmethod
    def _escape(s: str, quoted: bool = False) -> str:
        s = s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        return s.replace('"', "&quot;").replace("'", "&apos;") if quoted else s

    def lists(self, key: int) -> tuple:
        """The attributes and the namespaces of an element: two counts, each with its keys behind it."""
        c = Cursor(self.node(key).fields["lists"])
        out = tuple([key + c.svarint() for _ in range(c.svarint())] for _ in range(2))
        c.finish("the attributes and namespaces of an element")
        return out

    def xml(self) -> str:
        root = self.node(0)
        require(root.kind == XML_DOCUMENT, "a document that does not start with its root")
        out, work = [], [root.fields["first"]] if root.fields["first"] is not None else []
        while work:
            key = work.pop()
            if isinstance(key, str):
                out.append(key)
                continue
            node = self.node(key)
            if node.fields.get("right") is not None:
                work.append(node.fields["right"])
            if node.kind == ELEMENT:
                name = self._name(node, 0)
                attributes, namespaces = self.lists(key)
                out.append("<" + name)
                for n in namespaces:
                    space = self.node(n)
                    require(space.kind == NAMESPACE, "a namespace of another kind")
                    prefix = space.fields["prefix"]
                    out.append(" xmlns" + (":" + self.names[1][prefix] if prefix != -1 else ""))
                    out.append(f'="{self._escape(self.names[1][space.fields["uri"]], True)}"')
                for a in attributes:
                    attribute = self.node(a)
                    require(attribute.kind == ATTRIBUTE, "an attribute of another kind")
                    out.append(f' {self._name(attribute, 2)}="{self._escape(self.content(a).decode(), True)}"')
                if node.fields["first"] is None:
                    out.append("/>")
                else:
                    out.append(">")
                    work += [f"</{name}>", node.fields["first"]]
            elif node.kind == TEXT:
                out.append(self._escape(self.content(key).decode()))
            elif node.kind == COMMENT:
                out.append(f"<!--{self.content(key).decode()}-->")
            else:
                require(node.kind == INSTRUCTION, f"node {key} of kind {node.kind} in an XML document")
                out.append(f"<?{self._name(node, 3)} {self.content(key).decode()}?>")
        return "".join(out)
