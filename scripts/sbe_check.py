#!/usr/bin/env python3
"""Check SBE messages against the official schema files.

usage: sbe_check.py [--frames] SAMPLES SCHEMA...

SAMPLES has one JSON object per line, written by TestWriteSamples of internal/sbe.
The decoder knows the rules of SBE and takes everything else from the schema
files: templates, field order, types, sizes, null values, group and data headers.
Each decoded field must be equal to the value that went into the encoder, and the
samples must have shown the limits, null and empty values of each field.

With --frames, SAMPLES has the frames that examples/sbe-decoder -record has received
from a gateway, and the values that it has decoded. They need not show everything.
"""

import json
import struct
import sys
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict

# Schema ID and version, with the templates that internal/sbe encodes.
SCOPE = {
    (3, 5): [1, 4, 6, 50, 100, 101, 102, 103, *range(200, 217), 610],
    (1, 0): [10000, 10001, 10002, 10003],
}
FILTERS = {"PriceFilter", "LotSizeFilter", "NotionalFilter"}
NOT_A_RESULT = FILTERS | {"WebSocketResponse", "ServerShutdownEvent"}
# These have no Go field, because liquiflow always sends the same value.
FIXED = {
    "ErrorResponse.data": None,
    "ExchangeInfoResponse.exchangeFilters": [],
    "ExchangeInfoResponse.sors": [],
    "ExchangeInfoResponse.symbols.defaultSelfTradePreventionMode": 1,  # NONE
    "ExchangeInfoResponse.symbols.allowedSelfTradePreventionModes": 1 << 0,  # NONE
    "TradesResponse.trades.isBestMatch": 1,  # True
    "AggTradesResponse.aggTrades.isBestMatch": 1,  # True
}

FLOAT_MAX = struct.unpack("<f", b"\xff\xff\x7f\x7f")[0]
# Struct code, lowest, highest and null value, as in the SBE specification.
PRIMITIVES = {
    "int8": ("b", 1 - 2**7, 2**7 - 1, -(2**7)),
    "int16": ("h", 1 - 2**15, 2**15 - 1, -(2**15)),
    "int32": ("i", 1 - 2**31, 2**31 - 1, -(2**31)),
    "int64": ("q", 1 - 2**63, 2**63 - 1, -(2**63)),
    "uint8": ("B", 0, 2**8 - 2, 2**8 - 1),
    "uint16": ("H", 0, 2**16 - 2, 2**16 - 1),
    "uint32": ("I", 0, 2**32 - 2, 2**32 - 1),
    "uint64": ("Q", 0, 2**64 - 2, 2**64 - 1),
    "float": ("f", -FLOAT_MAX, FLOAT_MAX, None),  # null is NaN
}
# Any other attribute could change the layout, so it is an error.
KNOWN_ATTRIBUTES = {
    "types": set(),
    "message": {"name", "id", "description", "sinceVersion"},
    "field": {"name", "id", "type", "presence", "valueRef", "sinceVersion"},
    "group": {"name", "id", "dimensionType"},
    "data": {"name", "id", "type"},
    "type": {"name", "primitiveType", "length", "maxValue", "characterEncoding",
             "description", "sinceVersion"},
    "composite": {"name", "description"},
    "enum": {"name", "encodingType", "sinceVersion"},
    "set": {"name", "encodingType"},
    "validValue": {"name", "sinceVersion"},
    "choice": {"name"},
}


class Mismatch(Exception):
    pass


def tag(element):
    return element.tag.rpartition("}")[2]


def block_fields(element):
    """Returns the fields on the wire. A constant is only in the schema."""
    return [f for f in element if tag(f) == "field" and f.get("presence") != "constant"]


class Reader:
    def __init__(self, data):
        self.data, self.pos = data, 0

    def take(self, n):
        part = self.data[self.pos:self.pos + n]
        if len(part) != n:
            raise Mismatch(f"the message ends inside a field at byte {self.pos}")
        self.pos += n
        return part


class Schema:
    def __init__(self, path):
        root = ET.parse(path).getroot()
        if root.get("byteOrder") != "littleEndian":
            raise SystemExit(f"{path}: unknown byte order")
        for element in root.iterfind(".//*"):
            unknown = {a for a in element.attrib if not a.startswith("{")}
            unknown -= KNOWN_ATTRIBUTES[tag(element)]
            if unknown:
                raise SystemExit(f"{path}: unknown attributes {unknown} of {tag(element)}")
        self.key = int(root.get("id")), int(root.get("version"))
        self.types = {t.get("name"): t for t in root.find("types")}
        self.messages = {int(m.get("id")): m for m in root if tag(m) == "message"}
        self.seen = defaultdict(set)  # path of a field -> its special values

    def kind(self, type_name):
        return tag(self.types[type_name]) if type_name in self.types else "type"

    def encoding(self, type_name):
        """Returns size, struct code, lowest, highest and null value of a type."""
        if type_name == "mantissa128":  # the schema describes its value in words only
            return 16, None, 1 - 2**127, 2**127 - 1, -(2**127)
        primitive = type_name
        if type_name in self.types:
            t = self.types[type_name]
            if t.get("length"):
                raise SystemExit(f"unknown array type {type_name}")
            primitive = t.get("primitiveType") or t.get("encodingType")
        code, low, high, null = PRIMITIVES[primitive]
        return struct.calcsize(code), code, low, high, null

    def value(self, reader, field, path):
        type_name = field.get("type")
        size, code, low, high, null = self.encoding(type_name)
        raw = reader.take(size)
        v = struct.unpack("<" + code, raw)[0] if code else int.from_bytes(raw, "little", signed=True)
        if v == null or v != v:
            if field.get("presence") != "optional":
                raise Mismatch(f"{path} is required and has the null value")
            self.seen[path].add("null")
            return None
        if not low <= v <= high:
            raise Mismatch(f"{path}: {v} is outside of [{low}, {high}]")
        kind = self.kind(type_name)
        if kind == "enum" and v not in {int(x.text) for x in self.types[type_name]}:
            raise Mismatch(f"{path}: {v} is not a value of {type_name}")
        if kind == "set" and v & ~sum(1 << int(x.text) for x in self.types[type_name]):
            raise Mismatch(f"{path}: {v} has a bit that is not in {type_name}")
        self.seen[path].add(v if kind == "enum" else "value")
        labels = {"lowest": low, "highest": high, "zero": 0}
        self.seen[path].update(label for label, special in labels.items() if v == special)
        return v

    def header(self, reader, type_name):
        """Decodes the composite before a message, a group or data."""
        fields = {}
        for t in self.types[type_name]:
            name = t.get("name")
            if name == "varData":
                continue
            code, low, high, _ = PRIMITIVES[t.get("primitiveType")]
            high = int(t.get("maxValue", high))
            v, = struct.unpack("<" + code, reader.take(struct.calcsize(code)))
            if not low <= v <= high:
                raise Mismatch(f"{type_name}.{name}: {v} is outside of [{low}, {high}]")
            fields[name] = v
        return fields

    def message(self, data):
        reader = Reader(data)
        head = self.header(reader, "messageHeader")
        if (head["schemaId"], head["version"]) != self.key:
            raise Mismatch(f"schema {head['schemaId']}:{head['version']} in the header")
        element = self.messages.get(head["templateId"])
        if element is None:
            raise Mismatch(f"unknown template {head['templateId']}")
        name = element.get("name")
        self.check_block_length(element, head, name)
        fields = self.body(reader, element, name)
        if reader.pos != len(data):
            raise Mismatch(f"{name}: {len(data) - reader.pos} bytes after the end")
        self.seen[name].add("message")
        return {"message": name, "fields": fields}

    def check_block_length(self, element, head, path):
        size = sum(self.encoding(f.get("type"))[0] for f in block_fields(element))
        if head["blockLength"] != size:
            raise Mismatch(f"{path}: block length {head['blockLength']}, the schema has {size}")

    def body(self, reader, element, path):
        """Decodes the block, the groups and the data of a message or a group entry."""
        result = {}
        for f in block_fields(element):
            result[f.get("name")] = self.value(reader, f, f"{path}.{f.get('name')}")
        for member in element:
            name = member.get("name")
            if tag(member) == "group":
                result[name] = self.group(reader, member, f"{path}.{name}")
            elif tag(member) == "data":
                result[name] = self.data(reader, member, f"{path}.{name}")
        return result

    def group(self, reader, element, path):
        head = self.header(reader, element.get("dimensionType", "groupSizeEncoding"))
        self.check_block_length(element, head, path)
        self.seen[path].add("entries" if head["numInGroup"] else "empty")
        entries = [self.body(reader, element, path) for _ in range(head["numInGroup"])]
        # An entry with a single member stands for that member, as in JSON.
        return [next(iter(e.values())) for e in entries] if len(element) == 1 else entries

    def data(self, reader, element, path):
        length_type, data_type = self.types[element.get("type")]
        length = self.header(reader, element.get("type"))["length"]
        raw = reader.take(length)
        if length == 0:
            self.seen[path].add("empty")
        if data_type.get("characterEncoding") == "UTF-8":
            if length == PRIMITIVES[length_type.get("primitiveType")][2]:
                self.seen[path].add("longest")
            return raw.decode("utf-8")
        if length == 0:
            return None
        message = self.message(raw)
        self.seen[path].add(message["message"])
        return message

    def special_values(self, member, path):
        """Returns what the samples must have shown of a field, a group or data."""
        type_name = member.get("type")
        if path in FIXED:
            return set()
        if tag(member) == "group":
            return {"empty", "entries"}
        if tag(member) == "data":
            if self.types[type_name][1].get("characterEncoding"):
                return {"empty", "longest"}
            if path == "WebSocketResponse.result":
                return {self.messages[i].get("name") for i in SCOPE[self.key]} - NOT_A_RESULT
            return FILTERS
        need = {"null"} if member.get("presence") == "optional" else set()
        if type_name == "boolEnum":
            return need | {0, 1}
        if self.kind(type_name) in ("enum", "set"):
            return need
        return need | {"lowest", "highest", "zero"}

    def missing(self, element, path):
        for member in element:
            p = f"{path}.{member.get('name')}"
            if member.get("presence") == "constant":
                continue
            for label in sorted(self.special_values(member, p) - self.seen[p], key=str):
                yield f"{p}: no sample with {label}"
            if tag(member) == "group" and p not in FIXED:
                yield from self.missing(member, p)


def differences(want, got, path=""):
    """Compares the values that went in with the decoded ones, in both directions."""
    if isinstance(want, dict) and isinstance(got, dict):
        if want.get("message") != got.get("message"):
            yield f"{path}: message {got.get('message')}, want {want.get('message')}"
            return
        if "message" in want:
            path, want, got = want["message"], want["fields"], got["fields"]
        # The names differ only in upper and lower case: LastUpdateID, lastUpdateId.
        want = {name.lower(): value for name, value in want.items()}
        for name, value in got.items():
            p = f"{path}.{name}"
            if p in FIXED:
                yield from differences(FIXED[p], value, p)
            elif name.lower() not in want:
                yield f"{p}: the Go type has no such field"
            else:
                yield from differences(want.pop(name.lower()), value, p)
        for name in want:
            yield f"{path}.{name}: the schema has no such field"
    elif isinstance(want, list) and isinstance(got, list) and len(want) == len(got):
        for w, g in zip(want, got):
            yield from differences(w, g, path)
    elif want != got:
        yield f"{path}: {got!r:.200}, want {want!r:.200}"


def check_constant(schema, c):
    t = schema.types[c["Type"]]
    want = {x.get("name"): int(x.text) for x in t}.get(c["Name"])
    if want is not None and tag(t) == "set":
        want = 1 << want
    if c["Value"] != want:
        yield f"{c['Type']}.{c['Name']}: {c['Value']}, want {want}"


def check_message(schemas, sample):
    data, want = bytes.fromhex(sample["hex"]), sample["want"]
    try:
        # The header has the same layout in all schemas.
        head = next(iter(schemas.values())).header(Reader(data), "messageHeader")
        schema = schemas.get((head["schemaId"], head["version"]))
        if schema is None:
            raise Mismatch(f"unknown schema {head['schemaId']}:{head['version']}")
        yield from differences(want, schema.message(data))
    except (Mismatch, UnicodeDecodeError) as e:
        yield f"{want['message']}: {e}"


def main(samples_path, *schema_paths, frames=False):
    schemas = {s.key: s for s in map(Schema, schema_paths)}
    scope = {(1, 0): SCOPE[1, 0]} if frames else SCOPE
    if set(schemas) != set(scope):
        raise SystemExit(f"schemas {sorted(schemas)}, want {sorted(scope)}")

    errors, counts = [], Counter()
    with open(samples_path, encoding="utf-8") as samples:
        for number, line in enumerate(samples, 1):
            sample = json.loads(line)
            if "constant" in sample:
                counts["constant"] += 1
                found = check_constant(schemas[3, 5], sample["constant"])
            else:
                counts[sample["want"]["message"]] += 1
                found = check_message(schemas, sample)
            errors += [f"sample {number}: {e}" for e in found]

    for key, templates in scope.items():
        for template in templates:
            element = schemas[key].messages[template]
            name = element.get("name")
            print(f"{key[0]}:{key[1]} {template:>5} {name:<28} {counts[name]:>4} samples")
            if frames:
                continue
            if "message" not in schemas[key].seen[name]:
                errors.append(f"{name}: never decoded")
            errors += schemas[key].missing(element, name)

    if not counts:
        errors.append("no samples")
    if errors:
        print(*errors[:40], sep="\n", file=sys.stderr)
        raise SystemExit(f"sbe: {len(errors)} errors")
    print(f"sbe: ok, {sum(map(len, scope.values()))} messages, "
          f"{sum(counts.values()) - counts['constant']} samples, {counts['constant']} constants")


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a != "--frames"]
    if len(args) < 2:
        raise SystemExit(__doc__)
    main(*args, frames="--frames" in sys.argv)
