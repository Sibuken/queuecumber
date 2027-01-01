# SPDX-FileCopyrightText: Queuecumber contributors

"""Build immutable expressions for native subscription plans."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Never

if TYPE_CHECKING:
    from collections.abc import Iterable

_UNSET = object()


def parse_json(value: object) -> Expr:
    """Decode a JSON string or UTF-8 bytes."""
    return Expr("parse_json", (value,))


def decode_base64(value: object) -> Expr:
    """Decode padded standard Base64 into bytes."""
    return Expr("decode_base64", (value,))


def require(value: object, *, check: object = _UNSET) -> Expr:
    """Reject missing or null values. Only evaluate the value if the check passes."""
    if check is not _UNSET:
        value = if_else(check, value, None)
    return Expr("require", (value,))


def required_text(value: object) -> Expr:
    """Require a nonempty string without coercing or trimming it."""
    return require(value, check=is_string(value) & Expr("ne", (value, "")))


def as_string(value: object) -> Expr:
    """Convert a scalar to its text representation."""
    return Expr("as_string", (value,))


def as_int(value: object) -> Expr:
    """Read a signed 64-bit integer."""
    return Expr("as_int", (value,))


def as_float(value: object) -> Expr:
    """Read a finite floating point number."""
    return Expr("as_float", (value,))


def as_bool(value: object) -> Expr:
    """Read a boolean or its JSON text."""
    return Expr("as_bool", (value,))


def first(value: object) -> Expr:
    """Select the first array item."""
    return Expr("first", (value,))


def length(value: object) -> Expr:
    """Count array elements or the characters of a string."""
    return Expr("length", (value,))


def lower(value: object) -> Expr:
    """Convert a string to lowercase."""
    return Expr("lower", (value,))


def upper(value: object) -> Expr:
    """Convert a string to uppercase."""
    return Expr("upper", (value,))


def exists(value: object) -> Expr:
    """Test for presence, including explicit nulls."""
    return Expr("exists", (value,))


def is_null(value: object) -> Expr:
    """Test for an explicit JSON null."""
    return Expr("is_null", (value,))


def is_string(value: object) -> Expr:
    """Test whether the value is a string."""
    return Expr("is_string", (value,))


def is_object(value: object) -> Expr:
    """Test whether the value is an object."""
    return Expr("is_object", (value,))


@dataclass(frozen=True, slots=True, eq=False)
class Expr:  # noqa: PLW1641 - Symbolic comparisons preclude hashing.
    """A symbolic value. Only the Rust runtime evaluates it."""

    _op: str
    _args: tuple = ()

    def __bool__(self) -> Never:
        """Reject implicit truth tests, including Python and/or/not."""
        msg = "Use & | ~ with parenthesized subscription comparisons"
        raise TypeError(msg)

    def __getattr__(self, key: str) -> Expr:
        """Select a field, without interpreting dots in bracket keys."""
        if key.startswith("_"):
            raise AttributeError(key)
        return self[key]

    def __getitem__(self, key: str | int) -> Expr:
        """Select a literal key or nonnegative array index."""
        if type(key) is not str and (type(key) is not int or key < 0):
            msg = "Invalid path segment"
            raise ValueError(msg)
        if self._op == "path":
            return Expr("path", (*self._args, key))
        return Expr("get", (self, key))

    def __iter__(self) -> Never:
        """Prevent Python's sequence fallback from enumerating symbolic indices."""
        msg = "Use is_in or contains on subscription values"
        raise TypeError(msg)

    def is_in(self, values: object) -> Expr:
        """Check strict membership in a list."""
        return Expr("in", (self, values))

    def default(self, value: object) -> Expr:
        """Substitute only for missing values."""
        return Expr("default", (self, value))

    def version_matches(self, pattern: str) -> Expr:
        """Match a numeric major.minor or major.x pattern."""
        return Expr("version_matches", (self, pattern))

    def split(self, separator: str) -> Expr:
        """Split on a nonempty literal separator."""
        return Expr("split", (self, separator))

    def replace(self, old: str, new: str) -> Expr:
        """Replace all occurrences of a nonempty literal."""
        return Expr("replace", (self, old, new))

    def starts_with(self, prefix: object) -> Expr:
        """Check a string prefix."""
        return Expr("starts_with", (self, prefix))

    def contains(self, item: object) -> Expr:
        """Check substring or list membership."""
        return Expr("contains", (self, item))

    def __invert__(self) -> Expr:
        """Negate a boolean."""
        return Expr("not", (self,))

    def __eq__(self, other: object) -> Expr:  # pyrefly: ignore [bad-override]
        """Build a symbolic eq operation."""
        return Expr("eq", (self, other))

    def __ne__(self, other: object) -> Expr:  # pyrefly: ignore [bad-override]
        """Build a symbolic ne operation."""
        return Expr("ne", (self, other))

    def __lt__(self, other: object) -> Expr:
        """Build a symbolic lt operation."""
        return Expr("lt", (self, other))

    def __le__(self, other: object) -> Expr:
        """Build a symbolic le operation."""
        return Expr("le", (self, other))

    def __gt__(self, other: object) -> Expr:
        """Build a symbolic gt operation."""
        return Expr("gt", (self, other))

    def __ge__(self, other: object) -> Expr:
        """Build a symbolic ge operation."""
        return Expr("ge", (self, other))

    def __or__(self, other: object) -> Expr:
        """Build a symbolic or operation."""
        return Expr("or", (self, other))

    def __and__(self, other: object) -> Expr:
        """Build a symbolic and operation."""
        return Expr("and", (self, other))

    def __ror__(self, other: object) -> Expr:
        """Build a symbolic or operation."""
        return Expr("or", (other, self))

    def __rand__(self, other: object) -> Expr:
        """Build a symbolic and operation."""
        return Expr("and", (other, self))

    # The same expression builder supports both lower(x) and x.lower().
    parse_json = parse_json
    decode_base64 = decode_base64
    require = require
    required_text = required_text
    as_string = as_string
    as_int = as_int
    as_bool = as_bool
    as_float = as_float
    first = first
    length = length
    lower = lower
    upper = upper
    exists = exists
    is_null = is_null
    is_string = is_string
    is_object = is_object


class _Message:
    body = Expr("path", ("body",))
    headers = Expr("path", ("headers",))
    routing_key = Expr("path", ("routing_key",))


class _Source:
    id = Expr("path", ("source_id",))
    metadata = Expr("path", ("metadata",))


msg = _Message()
source = _Source()


def concat(first: object, *rest: object) -> Expr:
    """Join strings without implicit conversion."""
    return Expr("concat", (first, *rest))


def coalesce(first: object, *rest: object) -> Expr:
    """Select the first present non-null value."""
    return Expr("coalesce", (first, *rest))


def if_else(condition: object, yes: object, no: object) -> Expr:
    """Evaluate only the selected branch."""
    return Expr("if_else", (condition, yes, no))


def match(
    value: object,
    cases: Iterable[tuple[object, object]],
    *,
    default: object,
) -> Expr:
    """Lower ordered constant cases to nested lazy branches."""
    result = default
    for key, branch in reversed(list(cases)):
        if key is not None and type(key) not in (str, int, float, bool):
            msg = "Match cases must be JSON scalars"
            raise TypeError(msg)
        result = if_else(Expr("eq", (value, key)), branch, result)
    if not isinstance(result, Expr):
        msg = "Expected a non-empty case list"
        raise TypeError(msg)
    return result


def default(value: object, fallback: object) -> Expr:
    """Use fallback only for missing values."""
    return Expr("default", (value, fallback))


MAX_NODES = 2048
MAX_DEPTH = 32
MAX_PLAN = 256 * 1024
MAX_INT = 2**63 - 1
MIN_INT = -(2**63)


class Encoder:
    """Bound expansion of shared subexpressions, including literal collections."""

    def __init__(self) -> None:
        """Start a fresh per-plan budget."""
        self.remaining = MAX_NODES
        self.bytes = MAX_PLAN

    def _text(self, value: str) -> str:
        if len(value) > self.bytes:
            raise OverflowError
        self.bytes -= len(value.encode())
        if self.bytes < 0:
            raise OverflowError
        return value

    def visit(self, depth: int) -> None:
        """Charge one schema or expression node to this budget."""
        self.remaining -= 1
        if self.remaining < 0 or depth > MAX_DEPTH:
            raise OverflowError

    def node(self, value: object, depth: int = 1) -> dict:  # noqa: C901
        """Encode a node and its children without evaluating application code."""
        self.visit(depth)
        if isinstance(value, Expr):
            return self._expression(value, depth)
        if type(value) is dict:
            if not all(type(k) is str for k in value):
                raise TypeError
            fields = {self._text(k): self.node(v, depth + 1) for k, v in value.items()}
            return {"op": "object", "fields": fields}
        if type(value) is list:
            return {"op": "array", "items": [self.node(v, depth + 1) for v in value]}
        if type(value) is str:
            self._text(value)
        elif type(value) is int:
            if not MIN_INT <= value <= MAX_INT:
                raise OverflowError
        elif type(value) is float:
            if not math.isfinite(value):
                raise ValueError
        elif value is not None and type(value) is not bool:
            raise TypeError
        return {"op": "lit", "value": value}

    def _expression(self, expr: Expr, depth: int) -> dict:
        op, args = expr._op, expr._args  # noqa: SLF001 - Internal representation.
        if op == "path":
            if len(args) > MAX_DEPTH + 1:
                raise OverflowError
            for key in args:
                if isinstance(key, str):
                    self._text(key)
            return {"op": op, "root": args[0], "segments": list(args[1:])}
        return {"op": op, "args": [self.node(item, depth + 1) for item in args]}
