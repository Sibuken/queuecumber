# SPDX-FileCopyrightText: Queuecumber contributors

"""Generate Python bindings and Rust message definitions from protoc descriptors."""

import sys
from pathlib import Path

from google.protobuf.descriptor_pb2 import FieldDescriptorProto, FileDescriptorSet

file = FileDescriptorSet.FromString(Path(sys.argv[1]).read_bytes()).file[0]
for msg in file.message_type:
    for field in msg.field:
        field.ClearField("json_name")
Path(
    "python/queuecumber/_runtime/executor_pb2.py",
).write_text(f"""# Generated from executor.proto
from google.protobuf import descriptor_pool
from google.protobuf.internal import builder
DESCRIPTOR = descriptor_pool.Default().AddSerializedFile({file.SerializeToString()!r})
builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, globals())
builder.BuildTopDescriptorsAndMessages(DESCRIPTOR, __name__, globals())
""")
types = {
    3: "i64",
    4: "u64",
    8: "bool",
    9: "String",
    12: "Vec<u8>",
    13: "u32",
    14: "u32",
}

wire = {
    3: "int64",
    4: "uint64",
    8: "bool",
    9: "string",
    12: "bytes",
    13: "uint32",
    14: "uint32",
    11: "message",
}
lines = ["// Generated from executor.proto"]
for msg in file.message_type:
    lines.extend(
        [
            "#[derive(Clone,PartialEq,prost::Message,serde::Serialize,serde::Deserialize)]",
            "#[serde(default)]",
            f"pub struct {msg.name} {{",
        ],
    )
    checks = []
    for field in msg.field:
        typ = (
            types[field.type]
            if field.type != FieldDescriptorProto.TYPE_MESSAGE
            else field.type_name.split(".")[-1]
        )
        many = field.label == FieldDescriptorProto.LABEL_REPEATED
        mode = "repeated" if many else "optional"
        wrapper = "Vec" if many else "Option"
        lines.append(f'    #[prost({wire[field.type]}, {mode}, tag="{field.number}")]')
        lines.append(f"    pub {field.name}: {wrapper}<{typ}>,")
        if field.type == FieldDescriptorProto.TYPE_MESSAGE:
            checks.append(f"self.{field.name}.iter().all({typ}::valid)")
    for i, _group in enumerate(msg.oneof_decl):
        alternatives = [
            f"usize::from(self.{f.name}.is_some())"
            for f in msg.field
            if f.HasField("oneof_index") and f.oneof_index == i
        ]
        checks.append("(" + " + ".join(alternatives) + " == 1)")
    lines += [
        "}",
        f"impl {msg.name} {{ fn valid(&self)->bool {{",
        " && ".join(checks) or "true",
        "} }",
    ]
Path("crates/queuecumber/src/messages.in").write_text("\n".join(lines) + "\n")
