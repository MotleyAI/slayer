"""Reading a document's text as Ossie's loader does, and round-trip editing of it: only the nodes whose values change
are rewritten."""

from __future__ import annotations

import copy
import io
import json
import math
import re
import threading
from collections import OrderedDict
from collections.abc import Callable, MutableMapping, Sequence
from difflib import SequenceMatcher
from functools import lru_cache
from typing import Any

import ruamel.yaml.nodes
import yaml
from ruamel.yaml import YAML
from ruamel.yaml.comments import CommentedMap, CommentedSeq
from ruamel.yaml.resolver import VersionedResolver
from ruamel.yaml.scalarstring import ScalarString, SingleQuotedScalarString
from yaml.constructor import ConstructorError

from slayer.core.errors import UnreadableDocumentError

__all__ = ["edit_list_items", "edit_text", "parse_document_text", "renamed_keys", "without_vendor"]

_MERGE_TAG = "tag:yaml.org,2002:merge"
_STR_TAG = "tag:yaml.org,2002:str"
_IN_MAPPING = "while constructing a mapping"
_NOT_A_STRING = "a mapping key must be a string"


def _plain_key(*, parent: Any, index: Any, mapping: type, kind: Any, scalar: type, value: Any, implicit: Any) -> bool:
    """Whether a node resolved now is a plain mapping key other than ``<<``, which reads as its text."""
    return (isinstance(parent, mapping) and index is None and kind is scalar and bool(implicit[0])
            and value != "<<")


class _Loader(yaml.SafeLoader):
    """``SafeLoader`` reading a plain mapping key as its text and reporting a scalar it cannot build as a
    ``ConstructorError`` at its line, with YAML 1.1 merge precedence (as upstream Ossie's loader)."""

    _at: tuple[Any, Any] = (None, None)

    def descend_resolver(self, current_node: Any, current_index: Any) -> None:
        self._at = (current_node, current_index)
        super().descend_resolver(current_node, current_index)

    def resolve(self, kind: Any, value: Any, implicit: Any) -> Any:
        if _plain_key(parent=self._at[0], index=self._at[1], mapping=yaml.MappingNode, kind=kind,
                      scalar=yaml.ScalarNode, value=value, implicit=implicit):
            return _STR_TAG
        return super().resolve(kind, value, implicit)

    def construct_object(self, node: yaml.Node, deep: bool = False) -> Any:
        try:
            return super().construct_object(node, deep)
        except (ValueError, AttributeError, LookupError) as exc:
            raise ConstructorError(None, None, f"cannot build {node.value!r} as {node.tag.rsplit(':', 1)[-1]}",
                                   node.start_mark) from exc

    def flatten_mapping(self, node: yaml.MappingNode) -> None:
        merge: list[tuple[yaml.Node, yaml.Node]] = []
        index = 0
        while index < len(node.value):
            key_node, value_node = node.value[index]
            if key_node.tag == _MERGE_TAG:
                del node.value[index]
                merge += self._merge_sources(node, value_node)
            else:
                index += 1
        seen: set[int] = set()
        kept: list[tuple[yaml.Node, yaml.Node]] = []
        for pair in reversed(merge):  # one copy of each key node, so repeated aliases cannot grow the mapping
            if id(pair[0]) not in seen:
                seen.add(id(pair[0]))
                kept.append(pair)
        node.value = kept[::-1] + node.value

    def _merge_sources(self, node: yaml.MappingNode, value: yaml.Node) -> list[tuple[yaml.Node, yaml.Node]]:
        """The pairs ``<<: value`` merges, later sources first so earlier ones win."""
        if isinstance(value, yaml.MappingNode):
            self.flatten_mapping(value)
            return list(value.value)
        if not isinstance(value, yaml.SequenceNode):
            raise ConstructorError(_IN_MAPPING, node.start_mark,
                                   f"expected a mapping or list of mappings for merging, but found {value.tag}",
                                   value.start_mark)
        out: list[tuple[yaml.Node, yaml.Node]] = []
        for sub in reversed(value.value):
            if not isinstance(sub, yaml.MappingNode):
                raise ConstructorError(_IN_MAPPING, node.start_mark,
                                       f"expected a mapping for merging, but found {sub.tag}", sub.start_mark)
            self.flatten_mapping(sub)
            out += sub.value
        return out


def _line(node: yaml.Node) -> int:
    return node.start_mark.line + 1


def _built(loader: _Loader, node: yaml.ScalarNode, reasons: list[str]) -> tuple[bool, Any]:
    """``node`` built, or ``(False, None)`` with its reason recorded."""
    try:
        return True, loader.construct_object(node)
    except ConstructorError as exc:
        reasons.append(f"line {_line(node)}: {exc.problem}")
        return False, None


def _problems(loader: _Loader, node: yaml.Node, *, reasons: list[str], visited: set[int]) -> None:
    """Every repeated explicit key and unbuildable scalar under ``node``; merge directives may repeat."""
    if id(node) in visited:
        return
    visited.add(id(node))
    if isinstance(node, yaml.ScalarNode):
        if node.tag != _MERGE_TAG:
            _built(loader, node, reasons)
        return
    if isinstance(node, yaml.SequenceNode):
        for child in node.value:
            _problems(loader, child, reasons=reasons, visited=visited)
        return
    seen: dict[Any, int] = {}
    for key, value in node.value:
        if key.tag != _MERGE_TAG:
            _key_problems(loader, key, seen=seen, reasons=reasons, visited=visited)
        _problems(loader, value, reasons=reasons, visited=visited)


def _key_problems(loader: _Loader, key: yaml.Node, *, seen: dict[Any, int], reasons: list[str],
                  visited: set[int]) -> None:
    """``key`` not a string, or already in ``seen`` (its mapping's keys so far)."""
    if not isinstance(key, yaml.ScalarNode):
        reasons.append(f"line {_line(key)}: a mapping key must be a scalar")
        return
    visited.add(id(key))
    if key.tag != _STR_TAG:
        reasons.append(f"line {_line(key)}: {_NOT_A_STRING}, not {key.tag.rsplit(':', 1)[-1]} {key.value!r}")
        return
    ok, built = _built(loader, key, reasons)
    if ok and built in seen:
        reasons.append(f"line {_line(key)}: duplicate key {built!r} (first at line {seen[built]})")
    elif ok:
        seen[built] = _line(key)


def _declared_name(root: yaml.Node) -> str | None:
    if not isinstance(root, yaml.MappingNode):
        return None
    return next((v.value for k, v in root.value
                 if isinstance(k, yaml.ScalarNode) and k.value == "name" and isinstance(v, yaml.ScalarNode)), None)


def parse_document_text(text: str) -> Any:
    """A document's YAML or JSON text as data, read as Ossie's loader reads it; raises ``UnreadableDocumentError``
    listing every repeated key and unbuildable scalar."""
    try:
        return copy.deepcopy(_parsed_once(text))
    except RecursionError as exc:
        raise UnreadableDocumentError(reasons=["the document is too deeply nested"]) from exc


@lru_cache(maxsize=512)
def _parsed_once(text: str) -> Any:
    """``_parsed``, kept per text: a store re-reads its unchanged documents on every write. Callers get copies."""
    return _parsed(text)


def _parsed(text: str) -> Any:
    try:
        loader = _Loader(text)
    except yaml.YAMLError as exc:
        raise UnreadableDocumentError(reasons=[f"the document is not valid YAML or JSON: {exc}"]) from exc
    try:
        root = loader.get_single_node()
    except yaml.YAMLError as exc:
        raise UnreadableDocumentError(reasons=[f"the document is not valid YAML or JSON: {exc}"]) from exc
    if root is None:
        return None
    reasons: list[str] = []
    _problems(loader, root, reasons=reasons, visited=set())
    if not reasons:
        try:
            return loader.construct_document(root)
        except yaml.YAMLError as exc:
            reasons.append(f"the document is not valid YAML or JSON: {exc}")
    raise UnreadableDocumentError(reasons=reasons, name=_declared_name(root))


def without_vendor(node: Any, vendor: str) -> Any:
    """``node`` (plain data) with every ``nonportable_extensions`` entry of ``vendor`` removed, emptied lists too."""
    if isinstance(node, list):
        return [without_vendor(v, vendor) for v in node]
    if not isinstance(node, dict):
        return node
    out = {}
    for key, value in node.items():
        if key == "nonportable_extensions" and isinstance(value, list):
            value = [e for e in value if not (isinstance(e, dict) and str(e.get("vendor_name", "")).strip().upper()
                                              == vendor)]
            if not value:
                continue
        out[key] = without_vendor(value, vendor)
    return out

_JSON_INDENT = re.compile(r"\n([ \t]+)\S")


class _KeyResolver(VersionedResolver):
    """The round-trip resolver, reading and writing a plain mapping key as its text, as ``_Loader`` reads it."""

    _at: tuple[Any, Any] = (None, None)

    def descend_resolver(self, current_node: Any, current_index: Any) -> None:
        self._at = (current_node, current_index)
        super().descend_resolver(current_node, current_index)

    def resolve(self, kind: Any, value: Any, implicit: Any) -> Any:
        if _plain_key(parent=self._at[0], index=self._at[1], mapping=ruamel.yaml.nodes.MappingNode, kind=kind,
                      scalar=ruamel.yaml.nodes.ScalarNode, value=value, implicit=implicit):
            return self.DEFAULT_SCALAR_TAG
        return super().resolve(kind, value, implicit)


_KINDS = (bool, int, float, str)


def _kind(value: Any) -> type:
    return next((k for k in _KINDS if isinstance(value, k)), type(value))


def _pairs_below(a: Any, b: Any) -> list[tuple[Any, Any]] | None:
    """The pairs ``_same`` compares next for ``a`` and ``b``; ``None`` when they differ here."""
    if isinstance(a, MutableMapping) and isinstance(b, MutableMapping):
        return [(a[k], b[k]) for k in a] if a.keys() == b.keys() else None
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return list(zip(a, b)) if len(a) == len(b) else None
    if _kind(a) is _kind(b) and (a == b or (isinstance(a, float) and math.isnan(a) and math.isnan(b))):
        return []
    return None


def _same(a: Any, b: Any) -> bool:
    """``a == b``, scalar kinds included (``1``, ``1.0`` and ``True`` differ), NaN equal to NaN, mapping order
    ignored; at any depth, aliases that loop included."""
    stack, seen = [(a, b)], set()
    while stack:
        x, y = stack.pop()
        if (id(x), id(y)) in seen:
            continue
        if isinstance(x, (MutableMapping, list, tuple)):
            seen.add((id(x), id(y)))
        below = _pairs_below(x, y)
        if below is None:
            return False
        stack.extend(below)
    return True


_ITEM_KEYS = ("name", "concept")


def _named(items: list[Any], key: str) -> bool:
    names = [i.get(key) for i in items if isinstance(i, MutableMapping)]
    return len(names) == len(items) and all(isinstance(n, str) for n in names) and len(set(names)) == len(names)


def _reads_as_other(text: str) -> bool:
    """Whether a YAML 1.1 reader takes plain ``text`` for something other than that string (``no``, ``1.0``, ``~``)."""
    try:
        return yaml.safe_load(text) != text
    except (yaml.YAMLError, ValueError):  # a scalar the reader types but cannot construct (``2024-02-30``)
        return True


def _key(key: Any) -> Any:
    """``key`` as written: single-quoted when a YAML 1.1 reader would type it otherwise, a quoted key kept as it is;
    ``TypeError`` for a key that is not a string."""
    if not isinstance(key, str):
        raise TypeError(f"{_NOT_A_STRING}, not {key!r}")
    if isinstance(key, ScalarString):
        return key
    return SingleQuotedScalarString(key) if _reads_as_other(key) else key


def _string_keys(value: Any) -> Any:
    """``value``, checked to hold only string keys (``TypeError`` otherwise), at any depth."""
    stack, seen = [value], set()
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if isinstance(node, dict):
            for key in node:
                if not isinstance(key, str):
                    raise TypeError(f"{_NOT_A_STRING}, not {key!r}")
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    return value


def _written(value: Any) -> Any:
    """``value`` for the round-trip tree: every key and string a YAML 1.1 reader would type otherwise single-quoted."""
    if isinstance(value, str) and not isinstance(value, ScalarString):
        return SingleQuotedScalarString(value) if _reads_as_other(value) else value
    if isinstance(value, dict):
        return {_key(k): _written(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_written(v) for v in value]
    return value


def _apply_named_list(node: list[Any], desired: list[Any], *, held: list[Any], key: str) -> None:
    wanted = {d[key]: d for d in desired}
    for i in reversed(range(len(node))):
        if held[i][key] not in wanted:
            del node[i]
            del held[i]
    by_name = {logical[key]: (item, logical) for item, logical in zip(node, held)}
    for item in desired:
        if item[key] in by_name:
            _apply(by_name[item[key]][0], item, held=by_name[item[key]][1])
        else:
            node.append(_written(item))
            held.append(copy.deepcopy(item))
    _reorder(node, order=[d[key] for d in desired], held=held, key=key)


def _reorder(node: list[Any], *, order: list[Any], held: list[Any], key: str) -> None:
    """``node`` and ``held`` in the order of ``held``'s ``key`` in ``order``, each item keeping its comments."""
    position = {k: i for i, k in enumerate(order)}
    old = sorted(range(len(node)), key=lambda i: position[held[i][key]])
    if old == list(range(len(node))):
        return
    held[:] = [held[i] for i in old]
    items = [node[i] for i in old]
    comments = node.ca.items if isinstance(node, CommentedSeq) else None
    moved = {new: comments[i] for new, i in enumerate(old) if i in comments} if comments is not None else {}
    for new, item in enumerate(items):
        list.__setitem__(node, new, item)
    if comments is not None:
        comments.clear()
        comments.update(moved)


def _apply_list(node: list[Any], desired: list[Any], *, held: list[Any]) -> None:
    key = next((k for k in _ITEM_KEYS if held and desired and _named(held, k) and _named(desired, k)), None)
    if key is not None:
        _apply_named_list(node, desired, held=held, key=key)
        return
    kept = _subsequence(held, desired)
    if kept is not None:
        for i in reversed([i for i in range(len(node)) if i not in kept]):
            del node[i]
            del held[i]
        return
    node[:] = _written(desired)
    held[:] = copy.deepcopy(desired)


def _subsequence(held: list[Any], desired: list[Any]) -> set[int] | None:
    """Indices of ``held`` whose items, in order, equal ``desired``; ``None`` when ``desired`` is not a subsequence."""
    kept: set[int] = set()
    i = 0
    for want in desired:
        while i < len(held) and not _same(held[i], want):
            i += 1
        if i == len(held):
            return None
        kept.add(i)
        i += 1
    return kept


def _apply(node: MutableMapping[str, Any], desired: dict[str, Any], *, held: dict[str, Any]) -> None:
    """Rewrite ``node`` (whose data is ``held``) in place to equal ``desired``, keeping every unchanged node (and its
    comments) as it is; ``held`` follows, so a node shared through an alias is not rewritten twice."""
    for key in [k for k in node if k not in desired]:
        del node[key]
        held.pop(key, None)
        if isinstance(node, CommentedMap):
            node.ca.items.pop(key, None)  # a key added again later must not take back the dropped key's comments
    for key, value in desired.items():
        if key in node and key in held and _same(held[key], value):
            continue
        current, logical = node.get(key), held.get(key)
        if isinstance(current, MutableMapping) and isinstance(value, dict) and isinstance(logical, dict):
            _apply(current, value, held=logical)
        elif (isinstance(current, list) and isinstance(value, list) and isinstance(logical, list)
              and (isinstance(current, CommentedSeq) or value)):
            _apply_list(current, value, held=logical)
        else:
            node[_key(key)] = _written(value)
            held[key] = copy.deepcopy(value)


def _leading_spaces(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _guess_indent(text: str) -> tuple[int | None, int | None]:
    """``ruamel.yaml.util.load_yaml_guess_indent``'s ``(indent, block sequence indent)``, without its full load."""
    map_indent = indent = offset = previous_key = None
    key_indent = 0
    for line in text.splitlines():
        stripped = line.rstrip()
        content = stripped.lstrip()
        if content.startswith("- "):
            spaces = _leading_spaces(line)
            offset = spaces - key_indent
            after = spaces + 1 + _leading_spaces(line[spaces + 1:])
            if line[after] == "#":  # a comment after the dash
                continue
            indent = after - key_indent
            break
        if map_indent is None and previous_key is not None and stripped:
            depth = len(line) - len(line.lstrip(" -"))
            if depth > previous_key:
                map_indent = depth - previous_key
        if stripped.endswith(":"):
            key_indent = previous_key = _leading_spaces(line)
            continue
        previous_key = None
    return (map_indent if indent is None else indent), offset


def _yaml(text: str) -> YAML:
    indent, offset = _guess_indent(text)
    yaml = YAML()
    yaml.Resolver = _KeyResolver
    yaml.preserve_quotes = True
    yaml.width = 1 << 16
    sequence = indent or 2
    yaml.indent(mapping=2, sequence=sequence, offset=offset if offset is not None else max(sequence - 2, 0))
    return yaml


def _is_json(text: str) -> bool:
    return text.lstrip().startswith("{")


class _Pins:
    """Where base lines fall in ``ours``, located through the base lines matched to it."""

    def __init__(self, *, base: list[str], ours: list[str]) -> None:
        self.to_ours: dict[int, int] = {}
        for i, j, n in SequenceMatcher(a=base, b=ours, autojunk=False).get_matching_blocks():
            self.to_ours.update({i + k: j + k for k in range(n)})
        self.base_len = len(base)
        self.ours_len = len(ours)

    def start_of(self, s: int) -> int | None:
        """Where base line ``s`` starts in ``ours``, when a pinned neighbour locates it."""
        if s in (0, self.base_len):
            return 0 if s == 0 else self.ours_len
        if s - 1 in self.to_ours:
            return self.to_ours[s - 1] + 1
        return self.to_ours.get(s)

    def end_of(self, lo: int, e: int) -> int | None:
        """Where base lines ``lo:e`` end in ``ours``, when a pinned line locates it."""
        if e > lo and e - 1 in self.to_ours:
            return self.to_ours[e - 1] + 1
        if e == lo:
            return self.start_of(lo)
        return self.ours_len if e == self.base_len else self.to_ours.get(e)


def _regions(edits: Sequence[tuple[str, int, int, int, int]], *, pins: _Pins) -> list[list[int]]:
    """The base line ranges the edits touch, widened to pinned bounds and merged when they meet."""
    regions: list[list[int]] = []
    for tag, i1, i2, _, _ in edits:
        if tag == "equal":
            continue
        while pins.start_of(i1) is None:
            i1 -= 1
        while pins.end_of(i1, i2) is None:
            i2 += 1
        if regions and i1 <= regions[-1][1]:
            regions[-1][1] = max(regions[-1][1], i2)
        else:
            regions.append([i1, i2])
    return regions


def _to_theirs(i: int, *, edits: Sequence[tuple[str, int, int, int, int]], end: bool) -> int:
    """Where base line ``i`` falls in ``theirs``; at a hunk boundary, after (``end``) or before an insertion."""
    hits = [j1 + (i - i1) if tag == "equal" else (j2 if i == i2 else j1) if end else (j1 if i == i1 else j2)
            for tag, i1, i2, j1, j2 in edits if i1 <= i <= i2]
    return hits[-1] if end else hits[0]


def _splice(*, ours: str, base: str, theirs: str) -> str:
    """``ours`` with the line hunks turning ``base`` into ``theirs``; ``base`` is ``ours`` re-emitted, so its
    formatting-only differences from ``ours`` outside the hunks keep ``ours``' text."""
    o, b, t = ours.splitlines(keepends=True), base.splitlines(keepends=True), theirs.splitlines(keepends=True)
    pins = _Pins(base=b, ours=o)
    edits = SequenceMatcher(a=b, b=t, autojunk=False).get_opcodes()
    out: list[str] = []
    cursor = 0
    for lo, hi in _regions(edits, pins=pins):
        start, end = pins.start_of(lo), pins.end_of(lo, hi)
        assert start is not None and end is not None
        out += o[cursor:start] + t[_to_theirs(lo, edits=edits, end=False):_to_theirs(hi, edits=edits, end=True)]
        cursor = end
    return "".join(out + o[cursor:])


def edit_text(text: str, edit: Callable[[dict[str, Any]], dict[str, Any]]) -> str:
    """``text`` (YAML or JSON) after ``edit`` maps its data, as ``parse_document_text`` reads it, to the desired data;
    unchanged parts keep their text. Raises ``UnreadableDocumentError`` when ``parse_document_text`` refuses ``text``,
    ``TypeError`` when the desired data holds a key that is not a string."""
    parse_document_text(text)
    if _is_json(text):
        data = json.loads(text)
        found = _JSON_INDENT.search(text)
        indent = found.group(1) if found else None
        newline = "\n" if text.endswith("\n") else ""
        base = json.dumps(data, indent=indent, ensure_ascii=False) + newline
        desired = _string_keys(edit(json.loads(text)))
        try:
            _apply(data, desired, held=json.loads(text))
            theirs = json.dumps(data, indent=indent, ensure_ascii=False) + newline
        except RecursionError:
            return _as_json(desired, indent=indent) + newline
        return _faithful(ours=text, base=base, theirs=theirs)
    guess = _guess_indent(text)
    loaded = _take_tree(text, guess=guess) or _round_trip(text)
    desired = _string_keys(edit(parse_document_text(text)))
    if loaded is None:
        return text if _same(desired, parse_document_text(text)) else _re_emitted(desired)
    rt, tree, base = loaded
    try:
        _apply(tree, desired, held=parse_document_text(text))
        theirs = io.StringIO()
        rt.dump(tree, theirs)
    except RecursionError:
        return _re_emitted(desired)
    dumped = theirs.getvalue()
    result = _faithful(ours=text, base=base, theirs=dumped)
    if not _same(parse_document_text(result), desired):  # one tree node holds what the desired data splits
        return _re_emitted(desired)
    if result == dumped and not _merges(tree):
        _keep_tree(result, guess=guess, rt=rt, tree=tree)
    return result


#: Key renames by the path (keys and list indexes, as written) of the mapping holding the key: the new key, or ``None``.
Rename = Callable[[tuple[Any, ...], str], str | None]


def _rename_key(node: MutableMapping[str, Any], key: str, new: str) -> None:
    """Plain mapping ``node``'s ``key`` spelled ``new`` in its place."""
    items = [((new if k == key else k), v) for k, v in node.items()]
    node.clear()
    node.update(items)


def _renamed_in(node: Any, *, path: tuple[Any, ...], rename: Rename) -> None:
    if isinstance(node, MutableMapping):
        for key in list(node):  # NOSONAR(S7504) — a snapshot: the loop renames keys of node
            new = rename(path, key)
            here = key
            if new is not None and new != key and new not in node:
                _rename_key(node, key, new)
                here = new
            _renamed_in(node[here], path=(*path, key), rename=rename)
    elif isinstance(node, list):
        for i, value in enumerate(node):
            _renamed_in(value, path=(*path, i), rename=rename)


def _key_spans(node: Any, *, path: tuple[Any, ...], rename: Rename, out: list[tuple[int, int, str, str]]) -> None:
    """``(line, offset, key, new key)`` of every key of round-trip tree ``node`` that ``rename`` respells."""
    if isinstance(node, CommentedMap):
        for key in node:
            new = rename(path, key)
            if new is not None and new != key and new not in node:
                line, offset = node.lc.key(key)
                out.append((line, offset, key, new))
            _key_spans(node[key], path=(*path, key), rename=rename, out=out)
    elif isinstance(node, CommentedSeq):
        for i, value in enumerate(node):
            _key_spans(value, path=(*path, i), rename=rename, out=out)


def _respelled(text: str, spans: list[tuple[int, int, str, str]]) -> str | None:
    """``text`` with each span's key written as its new key, in its own quotes, else plain or as ``_key`` quotes it;
    ``None`` when one is not found where it is."""
    lines = text.splitlines(keepends=True)
    for line, offset, key, new in sorted(spans, reverse=True):
        rest = lines[line][offset:]
        quote = rest[:1] if rest[:1] in ("'", '"') else ""
        written = f"{quote}{key}{quote}"
        if not rest.startswith(written):
            return None
        respelled = f"{quote}{new}{quote}" if quote or not isinstance(_key(new), ScalarString) else \
            "'{}'".format(new.replace("'", "''"))
        lines[line] = lines[line][:offset] + respelled + rest[len(written):]
    return "".join(lines)


def renamed_keys(text: str, rename: Rename) -> str:
    """``text`` (YAML or JSON) with the keys ``rename`` names respelled in place; every other part keeps its text.
    Raises ``UnreadableDocumentError`` when ``parse_document_text`` refuses ``text``."""
    parse_document_text(text)
    if _is_json(text):
        found = _JSON_INDENT.search(text)
        indent = found.group(1) if found else None
        newline = "\n" if text.endswith("\n") else ""
        data = json.loads(text)
        base = json.dumps(data, indent=indent, ensure_ascii=False) + newline
        _renamed_in(data, path=(), rename=rename)
        return _faithful(ours=text, base=base, theirs=json.dumps(data, indent=indent, ensure_ascii=False) + newline)
    wanted = parse_document_text(text)
    _renamed_in(wanted, path=(), rename=rename)
    loaded = _round_trip(text)
    if loaded is not None:
        spans: list[tuple[int, int, str, str]] = []
        _key_spans(loaded[1], path=(), rename=rename, out=spans)
        respelled = _respelled(text, spans)
        if respelled is not None and _same(parse_document_text(respelled), wanted):
            return respelled
    return _re_emitted(wanted)


def _merges(tree: Any) -> bool:
    """Whether ``tree`` holds a ``<<`` merge, whose merged values ruamel does not refresh when the source changes."""
    stack, seen = [tree], set()
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if isinstance(node, CommentedMap):
            if node.merge:
                return True
            stack.extend(node.values())
        elif isinstance(node, CommentedSeq):
            stack.extend(node)
    return False


_TREE_CACHE_SIZE = 64
_trees: OrderedDict[str, tuple[tuple[int | None, int | None], YAML, Any]] = OrderedDict()
_trees_lock = threading.Lock()


def _take_tree(text: str, *, guess: tuple[int | None, int | None]) -> tuple[YAML, Any, str] | None:
    """The round-trip tree whose dump ``text`` is, removed from the cache, when dumped under ``text``'s indent guess."""
    with _trees_lock:
        found = _trees.pop(text, None)
    if found is None or found[0] != guess:
        return None
    return found[1], found[2], text


def _keep_tree(text: str, *, guess: tuple[int | None, int | None], rt: YAML, tree: Any) -> None:
    """Cache ``tree`` (whose dump is ``text``) for the next edit of ``text``."""
    with _trees_lock:
        _trees[text] = (guess, rt, tree)
        _trees.move_to_end(text)
        while len(_trees) > _TREE_CACHE_SIZE:
            _trees.popitem(last=False)


def _round_trip(text: str) -> tuple[YAML, Any, str] | None:
    """``text``'s round-trip loader, tree and re-emitted text; ``None`` when its nesting exceeds ruamel's recursion."""
    try:
        rt = _yaml(text)
        tree = rt.load(text)
        base = io.StringIO()
        rt.dump(tree, base)
    except RecursionError:
        return None
    return rt, tree, base.getvalue()


def _re_emitted(data: Any) -> str:
    """``data`` as block YAML, or as JSON (also YAML) when too deep for the YAML emitter and JSON holds it exactly;
    ``UnreadableDocumentError`` when the text would not read back."""
    try:
        text = yaml.safe_dump(_string_keys(data), sort_keys=False, allow_unicode=True, width=1 << 16)
    except RecursionError:
        return _as_json(data, indent="  ") + "\n"
    parse_document_text(text)
    return text


def _as_json(data: Any, *, indent: str | None) -> str:
    """``data`` as JSON; ``UnreadableDocumentError`` when JSON cannot hold it exactly."""
    try:
        text = json.dumps(data, indent=indent, ensure_ascii=False)
    except (TypeError, ValueError, RecursionError):
        text = None
    if text is None or not _same(parse_document_text(text), data):
        raise UnreadableDocumentError(reasons=["the document is too deeply nested"])
    return text


def _faithful(*, ours: str, base: str, theirs: str) -> str:
    """``_splice``'s text when it reads as ``theirs`` does, else ``theirs`` itself; ``UnreadableDocumentError`` when
    ``theirs`` does not read back."""
    wanted = parse_document_text(theirs)
    if ours == base:  # a text re-emitting as itself: the splice is ``theirs``
        return theirs
    spliced = _splice(ours=ours, base=base, theirs=theirs)
    try:
        if _same(parse_document_text(spliced), wanted):
            return spliced
    except UnreadableDocumentError:
        pass
    return theirs


def _item_spans(text: str, *, key: str) -> tuple[list[str], list[int], int, int] | None:
    """Block YAML ``text``'s lines, the first line of each item of its top-level block list ``key``, the end of the
    list and the column of its dashes; ``None`` for any other layout."""
    loaded = None if _is_json(text) else _round_trip(text)
    if loaded is None:
        return None
    tree = loaded[1]
    if not isinstance(tree, CommentedMap):
        return None
    seq = tree.get(key)
    if not isinstance(seq, CommentedSeq) or not seq or seq.fa.flow_style():
        return None
    lines = text.splitlines(keepends=True)
    starts: list[int] = []
    dashes: set[int] = set()
    for i in range(len(seq)):
        line, col = seq.lc.item(i)
        before = lines[line][:col].rstrip()
        if not before.endswith("-") or before[:-1].strip():
            return None
        starts.append(line)
        dashes.add(len(before) - 1)
    keys = list(tree)
    following = keys[keys.index(key) + 1:]
    end = tree.lc.key(following[0])[0] if following else len(lines)
    return (lines, starts, end, dashes.pop()) if len(dashes) == 1 else None


def _item_text(item_lines: list[str], *, dash: int, desired: dict[str, Any]) -> str:
    """One list item's text edited to ``desired``, its unchanged parts kept as written."""
    body = [line[dash + 2:] if i == 0 or not line[:dash + 2].strip() else line.lstrip(" ")
            for i, line in enumerate(item_lines)]
    edited = edit_text("".join(body), lambda _doc: desired)
    out = edited.splitlines(keepends=True)
    return "".join(f"{' ' * dash}{'- ' if i == 0 else '  '}{line}" if line.strip() else line
                   for i, line in enumerate(out))


def _new_item_text(desired: dict[str, Any], *, dash: int) -> str:
    """A new list item written in the list's style; PyYAML quotes a key a YAML 1.1 reader would retype."""
    dumped = yaml.safe_dump(_string_keys(desired), sort_keys=False, allow_unicode=True,
                            width=1 << 16).splitlines(keepends=True)
    return "".join(f"{' ' * dash}{'- ' if i == 0 else '  '}{line}" for i, line in enumerate(dumped))


def edit_list_items(text: str, *, key: str, item_key: str, desired: list[dict[str, Any]]) -> str:
    """``text`` with its top-level list ``key`` rewritten to ``desired``, items matched by ``item_key``: an unchanged
    item keeps its text, a changed one is edited within its own span, a new one is written in the list's style."""
    _string_keys(desired)
    spans = _item_spans(text, key=key)
    held = parse_document_text(text)
    if spans is None or not isinstance(held, dict):
        return edit_text(text, lambda doc: {**doc, key: desired})
    lines, starts, end, dash = spans
    items = held[key]
    chunks = {str(item.get(item_key)): (item, lines[start:stop]) for item, start, stop in
              zip(items, starts, [*starts[1:], end]) if isinstance(item, dict)}
    out: list[str] = []
    for item in desired:
        found = chunks.get(str(item.get(item_key)))
        if found is None:
            out.append(_new_item_text(item, dash=dash))
        elif _same(found[0], item):
            out.append("".join(found[1]))
        else:
            out.append(_item_text(found[1], dash=dash, desired=item))
    if out and not out[-1].endswith("\n"):
        out[-1] += "\n"
    result = "".join(lines[:starts[0]] + out + lines[end:])
    expected = {**held, key: desired}
    try:
        if _same(parse_document_text(result), expected):
            return result
    except UnreadableDocumentError:
        pass
    return edit_text(text, lambda doc: {**doc, key: desired})
