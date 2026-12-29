"""A schema registry and the Confluent wire format.

Wire format: magic byte 0x00, a 4-byte big-endian schema id, then the payload.
Real Confluent payloads are Avro, Protobuf or JSON Schema. Here the payload is
compact JSON checked against a small record schema, which keeps the rules the
tasks depend on: ids, versions per subject, compatibility, and defaults when a
reader schema differs from the writer's.

A schema: {"name": str, "fields": [{"name": str, "type": T, "default"?: value}]}
with T one of "int", "float", "string", "bool". A field with a default is optional.

Compatibility follows Avro's reading rule: reader R can read data written with W
when every field of R is in W with the same type, or has a default.
- BACKWARD: the new schema can read data written with the latest one.
- FORWARD: the latest schema can read data written with the new one.
- FULL: both. NONE: no check.
As in Confluent's non-transitive modes, only the latest version is checked.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Literal

MAGIC = 0
Compatibility = Literal["BACKWARD", "FORWARD", "FULL", "NONE"]
_TYPES: dict[str, tuple[type, ...]] = {
    "int": (int,),
    "float": (int, float),
    "string": (str,),
    "bool": (bool,),
}


class SerializationError(Exception):
    """The bytes are not a valid record for any registered schema (a poison pill)."""


class IncompatibleSchema(Exception):
    pass


class InvalidSchema(Exception):
    pass


def _type_ok(value: Any, type_name: str) -> bool:
    if type_name != "bool" and isinstance(value, bool):
        return False  # bool is an int in Python, but not in a schema
    return isinstance(value, _TYPES[type_name])


def _check_schema(schema: dict[str, Any]) -> None:
    if not isinstance(schema.get("name"), str) or not isinstance(schema.get("fields"), list):
        raise InvalidSchema("a schema needs a name and a list of fields")
    names = set()
    for f in schema["fields"]:
        if not isinstance(f, dict) or not isinstance(f.get("name"), str):
            raise InvalidSchema(f"bad field {f!r}")
        if f.get("type") not in _TYPES:
            raise InvalidSchema(f"field {f['name']!r}: unknown type {f.get('type')!r}")
        if f["name"] in names:
            raise InvalidSchema(f"duplicate field {f['name']!r}")
        if "default" in f and not _type_ok(f["default"], f["type"]):
            raise InvalidSchema(f"field {f['name']!r}: default does not match its type")
        names.add(f["name"])


def _fields(schema: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {f["name"]: f for f in schema["fields"]}


def can_read(reader: dict[str, Any], writer: dict[str, Any]) -> bool:
    w = _fields(writer)
    for name, f in _fields(reader).items():
        if name in w:
            if w[name]["type"] != f["type"]:
                return False
        elif "default" not in f:
            return False
    return True


def validate(data: Any, schema: dict[str, Any]) -> None:
    """Data written with `schema` must have exactly its fields, with the right types."""
    if not isinstance(data, dict):
        raise SerializationError("payload is not a JSON object")
    fields = _fields(schema)
    extra = set(data) - set(fields)
    if extra:
        raise SerializationError(f"unknown fields {sorted(extra)} for {schema['name']}")
    for name, f in fields.items():
        if name not in data:
            raise SerializationError(f"missing field {name!r} for {schema['name']}")
        if not _type_ok(data[name], f["type"]):
            raise SerializationError(f"field {name!r} is not {f['type']}")


@dataclass(frozen=True)
class Decoded:
    schema_id: int
    subject: str
    version: int
    data: dict[str, Any]


class SchemaRegistry:
    def __init__(self, default_compatibility: Compatibility = "BACKWARD") -> None:
        self.default_compatibility = default_compatibility
        self._by_id: dict[int, tuple[str, int, dict[str, Any]]] = {}
        self._subjects: dict[str, list[int]] = {}
        self._compat: dict[str, Compatibility] = {}
        self._next_id = 1

    # ---- subjects ----

    def set_compatibility(self, subject: str, level: Compatibility) -> None:
        self._compat[subject] = level

    def compatibility(self, subject: str) -> Compatibility:
        return self._compat.get(subject, self.default_compatibility)

    def register(self, subject: str, schema: dict[str, Any]) -> int:
        """Register a schema under a subject and return its id. Registering a schema
        identical to one already under the subject returns that id (as Confluent does)."""
        _check_schema(schema)
        versions = self._subjects.setdefault(subject, [])
        for sid in versions:
            if self._by_id[sid][2] == schema:
                return sid
        if versions:
            latest = self._by_id[versions[-1]][2]
            level = self.compatibility(subject)
            backward = can_read(schema, latest)
            forward = can_read(latest, schema)
            ok = {"BACKWARD": backward, "FORWARD": forward,
                  "FULL": backward and forward, "NONE": True}[level]
            if not ok:
                raise IncompatibleSchema(
                    f"{subject}: new schema is not {level} compatible with version {len(versions)}"
                )
        sid = self._next_id
        self._next_id += 1
        versions.append(sid)
        self._by_id[sid] = (subject, len(versions), json.loads(json.dumps(schema)))
        return sid

    def schema(self, schema_id: int) -> dict[str, Any]:
        try:
            return self._by_id[schema_id][2]
        except KeyError:
            raise SerializationError(f"unknown schema id {schema_id}") from None

    def latest_id(self, subject: str) -> int:
        return self._subjects[subject][-1]

    def versions(self, subject: str) -> list[int]:
        return list(self._subjects.get(subject, []))

    # ---- wire format ----

    def encode(self, schema_id: int, data: dict[str, Any]) -> bytes:
        validate(data, self.schema(schema_id))
        body = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
        return bytes([MAGIC]) + schema_id.to_bytes(4, "big") + body

    def decode(self, value: bytes | None, reader: dict[str, Any] | None = None) -> Decoded:
        """Decode and validate. With a `reader` schema, project the data onto it:
        reader fields missing from the data take their defaults, and fields the
        reader doesn't know are dropped."""
        if value is None or len(value) < 5 or value[0] != MAGIC:
            raise SerializationError("not in the wire format (missing magic byte 0)")
        schema_id = int.from_bytes(value[1:5], "big")
        subject, version, writer = self._by_id.get(schema_id, (None, 0, None))
        if writer is None:
            raise SerializationError(f"unknown schema id {schema_id}")
        try:
            data = json.loads(value[5:])
        except (ValueError, UnicodeDecodeError) as exc:
            raise SerializationError(f"payload is not JSON: {exc}") from None
        validate(data, writer)
        if reader is not None:
            if not can_read(reader, writer):
                raise SerializationError(
                    f"reader {reader['name']} cannot read schema id {schema_id}"
                )
            data = {name: data[name] if name in data else f["default"]
                    for name, f in _fields(reader).items()}
        return Decoded(schema_id, subject, version, data)
