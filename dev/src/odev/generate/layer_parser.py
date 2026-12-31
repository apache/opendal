# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Read layer constructors, options, and registry keys from the Rust facade and its crates."""

import ast
import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

from tree_sitter import Node

from ..lint.rust_ast import text, walk
from . import parser, rust, rustdoc

FACADE = Path("rust/opendal/Cargo.toml")
TERMINALS = ("register_global", "register_default", "build", "register")


@dataclass
class Config:
    name: str
    value_type: str
    required: bool
    group: str
    default_value: str | None
    example: str | None
    values: list[str]
    registry_key: str | None
    rust_method: str
    rust_type: str
    is_builder_method: bool
    mut_ref_self: bool
    takes_owned_string: bool
    rust_only: bool
    deprecated: parser.AttrDeprecated | None
    comments: str

    @property
    def summary(self):
        return self.comments.strip().partition("\n")[0].strip()


@dataclass
class Constructor:
    is_unit_struct: bool
    has_new: bool = False
    has_zero_arg_new: bool = False
    new_returns_result: bool = False
    has_builder: bool = False
    # Terminal name -> (number of arguments, returns Result).
    terminals: dict[str, tuple[int, bool]] = field(default_factory=dict)


@dataclass
class Layer:
    slug: str
    name: str
    feature: str | None
    registry_name: str | None
    deprecated: parser.AttrDeprecated | None
    description: str
    note: str
    configs: list[Config]
    registry_keys: set[str]
    ctor: Constructor


def parse() -> list[Layer]:
    manifest = tomllib.loads(FACADE.read_text(encoding="utf-8"))
    paths = {
        name: dep["path"]
        for table in [manifest, *manifest.get("target", {}).values()]
        for name, dep in table.get("dependencies", {}).items()
        if isinstance(dep, dict) and "path" in dep
    }
    layers = [parse_layer("capability-override", None, [Path("rust/core/src/layers/capability_override.rs")])]
    for feature, targets in manifest["features"].items():
        if not feature.startswith("layers-"):
            continue
        dep = next((s[4:] for s in targets if s.startswith("dep:")), None)
        if not dep:
            raise ValueError(f"feature `{feature}` has no `dep:` target")
        if dep not in paths:
            raise ValueError(f"dependency `{dep}` for `{feature}` has no local path")
        src = FACADE.parent / paths[dep] / "src"
        files = [src / "lib.rs"]
        if (src / "config.rs").exists():
            files.append(src / "config.rs")
        layers.append(parse_layer(feature[7:], feature, files))
    return sorted(layers, key=lambda layer: layer.slug)


def binding_layers(names, features):
    """Select enabled declarative layers in the binding's public union order."""
    registered = {layer.registry_name: layer for layer in parse() if layer.registry_name}
    for name in ("capability_override", *names):
        if name != "capability_override" and "layers-" + name.replace("_", "-") not in features:
            continue
        if name not in registered:
            raise ValueError(f"parsed layer not found for registry name `{name}`")
        yield name, [c for c in registered[name].configs if c.registry_key is not None]


def parse_layer(slug: str, feature: str | None, files: list[Path]) -> Layer:
    name = "".join(word.capitalize() for word in slug.split("-")) + "Layer"
    struct = None
    registry_name = None
    keys = set()
    impls = {name: [], name + "Builder": []}
    for path in files:
        root = rust.parse(path)
        for item in rust.items(root, "struct_item"):
            if rust.public(item) and rust.name(item) == name:
                struct = item
        for func in rust.items(root, "function_item"):
            if rust.public(func) and re.fullmatch("register_.*_layer", rust.name(func)):
                registry_name = read_registry(func, keys) or registry_name
        for impl in rust.items(root, "impl_item"):
            if impl.child_by_field_name("trait"):
                continue
            target = rust.type_name(text(impl.child_by_field_name("type"))).partition("<")[0]
            if target in impls:
                impls[target].append(impl)
    if struct is None:
        raise ValueError(f"struct `{name}` not found in {files[0]}")

    ctor = Constructor(is_unit_struct=struct.child_by_field_name("body") is None)
    configs = {}
    for target, blocks in impls.items():
        for block in blocks:
            bounds = generic_bounds(block)
            for method in rust.items(block.child_by_field_name("body"), "function_item"):
                if rust.public(method):
                    for config in method_configs(method, target != name, bounds, keys, ctor):
                        configs.setdefault(config.name, config)
    description, note = struct_docs(struct)
    return Layer(
        slug,
        name,
        feature,
        registry_name,
        parser.deprecated(struct),
        description,
        note,
        sorted(configs.values(), key=lambda c: c.rust_only),
        keys,
        ctor,
    )


def read_registry(func: Node, keys: set[str]) -> str | None:
    name = None
    for node in walk(func):
        if node.type == "call_expression":
            callee = node.child_by_field_name("function")
            if callee.type == "field_expression":
                method = text(callee.child_by_field_name("field"))
                if method not in ("register_layer", "get"):
                    continue
            elif text(callee) == "parse_limit":
                method = "parse_limit"
            else:
                continue
            args = [arg for arg in node.child_by_field_name("arguments").named_children if not arg.is_extra]
        elif node.type == "tuple_expression" and node.parent.type == "array_expression":
            # Some registrations iterate over (key, &mut field) pairs.
            args = [arg for arg in node.named_children if not arg.is_extra]
            if len(args) != 2:
                continue
            method = "pair"
        else:
            continue
        if not args:
            continue
        if args[0].type == "string_literal":
            value = ast.literal_eval(text(args[0]))
        elif args[0].type == "raw_string_literal":
            value = text(args[0]).split('"', 1)[1].rsplit('"', 1)[0]
        else:
            continue
        if method == "register_layer":
            name = value
        else:
            keys.add(value)
    return name


MARKER = re.compile(
    r"<!--\s*@(option|group|default|example|param-example|values|registry-key|required|rust-only|"
    r"param|summary|note)\s+(\S.*?)\s*-->"
)


def clean_rustdoc_line(line: str) -> str:
    def rewrite(match):
        label, target = match.groups()
        if label is None or (target and target.startswith(("(http://", "(https://"))):
            return match[0]
        if label.startswith("`") and label.endswith("`"):
            return "`" + re.sub(r"^(Self|opendal_core)::", "", label[1:-1]) + "`"
        if target:
            return label
        return f"`{label}`" if "::" in label else match[0]

    return re.sub(
        r"`[^`]*`|\[([^\]]*)\](\([^)]*\)|\[[^\]]*\])?", rewrite, rustdoc.strip_rust_path_links(line)
    )


def docs(item: Node):
    markers = {}
    paragraphs = []
    current = []
    heading = None
    in_code = False
    for line in [*rustdoc.doc_lines(item), ""]:
        if re.fullmatch(r"<!--\s*@skip\s*-->", line):
            markers["skip"] = True
            continue
        if marker := MARKER.fullmatch(line):
            key, value = marker.groups()
            if key in ("param", "param-example"):
                parts = value.split(":", 1) if key == "param" else value.split(None, 1)
                if len(parts) == 2:
                    markers.setdefault(key, {})[parts[0].strip()] = parts[1].strip()
            else:
                markers[key] = value
            continue
        if line.startswith("```"):
            in_code = not in_code
            continue
        if in_code:
            continue
        if not line or line.startswith("#"):
            if current:
                paragraphs.append((heading, " ".join(current)))
                current.clear()
            if line:
                heading = line.lstrip("#").strip().lower()
            continue
        if item.type == "struct_item":
            if line.startswith(("- ", "* ")):
                continue
        elif line.startswith("Default:") or heading in (
            "example",
            "examples",
            "panic",
            "panics",
            "safety",
            "operator configuration",
        ):
            continue
        current.append(clean_rustdoc_line(line))
    return markers, paragraphs


def struct_docs(item: Node) -> tuple[str, str]:
    markers, paragraphs = docs(item)
    intro = [p for heading, p in paragraphs if heading is None]
    notes = [p for heading, p in paragraphs if heading in ("note", "notes")]
    sentence, sep, rest = (intro[0] if intro else "").partition(". ")
    summary = (
        (sentence + sep.strip()).removeprefix(f"`{rust.name(item)}` ").removeprefix(rust.name(item) + " ")
    )
    summary = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", summary[:1].upper() + summary[1:]).replace("`", "")
    note = " ".join([rest.strip(), *(intro[1:2] or notes[:1])]).strip()
    return markers.get("summary", summary), markers.get("note", note)


def trait_bounds(node: Node, generics: dict[str, str]) -> str:
    def traits(bound):
        if bound.type in ("trait_bounds", "bounded_type", "abstract_type"):
            for child in bound.named_children:
                yield from traits(child)
        elif bound.type != "lifetime":
            name = rust_type(bound, generics)
            if name not in ("Send", "Sync"):
                yield name

    return "impl " + (" + ".join(traits(node)) or "Trait")


def generic_bounds(item: Node) -> dict[str, str]:
    result = {}
    if params := item.child_by_field_name("type_parameters"):
        for param in rust.items(params, "type_parameter"):
            bounds = param.child_by_field_name("bounds")
            result[rust.name(param)] = trait_bounds(bounds, {}) if bounds else rust.name(param)
    for clause in rust.items(item, "where_clause"):
        for predicate in rust.items(clause, "where_predicate"):
            left = predicate.child_by_field_name("left")
            if left.type == "type_identifier":
                result[text(left)] = trait_bounds(predicate.child_by_field_name("bounds"), {})
    return result


def rust_type(node: Node, generics: dict[str, str]) -> str:
    if node.type in ("abstract_type", "bounded_type"):
        return trait_bounds(node, generics)
    if node.type == "reference_type":
        prefix = "&mut " if any(rust.items(node, "mutable_specifier")) else "&"
        return prefix + rust_type(node.child_by_field_name("type"), generics)
    if node.type == "generic_type":
        outer = rust_type(node.child_by_field_name("type"), generics)
        args = [
            rust_type(child, generics)
            for child in node.child_by_field_name("type_arguments").named_children
            if child.type not in ("type_binding", "integer_literal")
        ]
        return f"{outer}<{', '.join(args)}>" if args else outer
    if node.type == "function_type" and (trait := node.child_by_field_name("trait")):
        args = [rust_type(c, generics) for c in node.child_by_field_name("parameters").named_children]
        output = node.child_by_field_name("return_type")
        suffix = " -> " + rust_type(output, generics) if output else ""
        return f"{rust_type(trait, generics)}({', '.join(args)}){suffix}"
    if node.type in ("type_identifier", "scoped_type_identifier", "primitive_type", "lifetime"):
        name = text(node).split("::")[-1]
        return generics.get(name, name)
    return "custom"


def classify(signature: str) -> str:
    match signature:
        case "bool":
            return "bool"
        case "u8" | "u16" | "u32" | "u64" | "usize" | "i32" | "i64":
            return "integer"
        case "f32" | "f64":
            return "float"
        case "&str" | "&mut str" | "str" | "String":
            return "string"
        case "Duration" | "SignedDuration":
            return "duration"
        case "Operator":
            return "operator"
        case "Vec<f32>" | "Vec<f64>":
            return "list<float>"
        case "Vec<String>":
            return "list<string>"
        case _:
            return "custom"


def method_configs(method: Node, builder: bool, bounds: dict[str, str], keys: set[str], ctor: Constructor):
    name = rust.name(method)
    args = method.child_by_field_name("parameters")
    receiver = next(rust.items(args, "self_parameter"), None)
    params = list(rust.items(args, "parameter"))
    output = method.child_by_field_name("return_type")
    fallible = output is not None and rust.type_name(text(output)).partition("<")[0] == "Result"
    constructor = name == "new" and receiver is None
    if not builder and constructor:
        ctor.has_new = True
        ctor.has_zero_arg_new = not params
        ctor.new_returns_result = fallible
    if name == "builder" and not builder and receiver is None:
        ctor.has_builder = True
    if builder and receiver and name in TERMINALS:
        ctor.terminals[name] = (len(params), fallible)
    if name in TERMINALS or name in ("builder", "default") or (constructor and not params):
        return

    markers, paragraphs = docs(method)
    if "skip" in markers:
        return
    prose = "\n\n".join(p for _, p in paragraphs).strip()
    values = [v.strip() for v in markers.get("values", "").split(",") if v.strip()]
    generics = bounds | generic_bounds(method)
    types = [rust_type(p.child_by_field_name("type"), generics) for p in params]
    default = markers.get("default")
    if constructor:
        options = []
        for param, signature in zip(params, types):
            pattern = param.child_by_field_name("pattern")
            key = text(pattern) if pattern.type == "identifier" else "value"
            option = key if "param" in markers else markers.get("option", key)
            options.append((option, signature, key))
    elif receiver and not params:
        if not name.startswith(("with_", "without_")):
            return
        default = markers.get("default", "true" if name.startswith("without_") else "false")
        values = []
        options = [(markers.get("option", name.split("_", 1)[1]), "bool", None)]
    elif builder or name.startswith("with_") or name == "from_overrides" or "option" in markers:
        options = [(markers.get("option", name.removeprefix("with_")), ", ".join(types), None)]
    else:
        return

    for option, signature, param_name in options:
        if not constructor and len(params) > 1:
            kind, rust_only = "custom", False
        else:
            kind = "enum" if values else classify(signature)
            rust_only = kind in ("custom", "list<float>")
        yield Config(
            name=option,
            value_type=kind,
            required=markers["required"] == "true" if "required" in markers else constructor,
            group=markers.get("group", "General"),
            default_value=default,
            example=markers.get("param-example", {}).get(param_name, markers.get("example")),
            values=values,
            registry_key=markers.get("registry-key", option if option in keys else None),
            rust_method=name,
            rust_type=signature,
            is_builder_method=builder,
            mut_ref_self=receiver is not None
            and text(receiver).startswith("&")
            and any(rust.items(receiver, "mutable_specifier")),
            takes_owned_string=signature == "String",
            rust_only=markers["rust-only"] == "true" if "rust-only" in markers else rust_only,
            deprecated=parser.deprecated(method),
            comments=markers.get("param", {}).get(param_name, prose),
        )
