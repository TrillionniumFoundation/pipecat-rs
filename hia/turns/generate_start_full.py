#!/usr/bin/env python3
"""Author the complete native start profile and its arena-relative Wake closure.

This is a closed source transform, not a runtime adapter. The compiled output is
ordinary HIA; buffer descriptors retain their original provenance. Outer policy
validation proves each arena span before calling its private Wake operations.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import re


HERE = Path(__file__).resolve().parent
ROOTS = {
    "pc_wake_valid", "pc_wake_process", "pc_wake_tick", "pc_wake_advance_inner",
    "pc_wake_notify_started", "pc_wake_reset", "pc_wake_phrase",
    "pc_wake_write_phrase", "pc_wake_traits", "pc_wake_pattern_cost",
}


def parameters(raw):
    if not raw:
        return []
    return [tuple(item.strip().split(":")) for item in raw.split(",")]


def normalize(text, signatures):
    """Make the template's block-local spelling globally unique per function."""
    result, mapping, entry, current, discarded = [], {}, None, None, 0
    for line in text.splitlines():
        if line.startswith("fn "):
            entry = re.search(r" entry\((\w+)\)$", line).group(1)
            current = None
            discarded = 0
            mapping = {}
            result.append(line)
            continue
        block = re.fullmatch(r"block (\w+)\((.*)\)", line)
        if block:
            name, raw = block.groups()
            current = name
            mapping = {value: name + "__" + value for value, _ in parameters(raw)} if name != entry else {}
            line = "block " + name + "(" + ",".join(mapping.get(value, value) + ":" + kind
                                                      for value, kind in parameters(raw)) + ")"
            result.append(line)
            continue
        if line == "end":
            mapping = {}
            result.append(line)
            continue
        if line.startswith("  _ = call("):
            target = re.search(r'"function":"(\w+)"', line).group(1)
            outputs = []
            for kind in signatures[target]:
                discarded += 1
                outputs.append("discard_" + str(discarded) + ":" + kind)
            line = line.replace("_ =", ",".join(outputs) + " =", 1)
        binding = re.match(r"\s*(.+?) = ", line)
        if binding:
            for value in binding.group(1).split(","):
                if ":" in value:
                    name = value.strip().split(":", 1)[0]
                    if name not in mapping and current is not None and current != entry:
                        mapping[name] = current + "__" + name
        if mapping:
            code, separator, attributes = line.partition(" {")
            code = re.sub(r"\b[A-Za-z_][A-Za-z_0-9]*\b(?!\s*\()",
                          lambda m: mapping.get(m.group(0), m.group(0)), code)
            line = code + separator + attributes
        result.append(line)
    return "\n".join(result).rstrip() + "\n"


def arena_closure():
    source = (HERE / "wake.hia").read_text()
    functions = {m.group(1): m.group(0) for m in
                 re.finditer(r"^fn (\w+)\([^\n]*\n.*?^end$", source, re.M | re.S)}
    needed, pending = set(ROOTS), list(ROOTS)
    while pending:
        current = pending.pop()
        for target in re.findall(r'"function":"(\w+)"', functions[current]):
            if target in functions and target not in needed:
                needed.add(target)
                pending.append(target)
    names = {name: name.replace("pc_wake_", "pc_full_wake_", 1) for name in needed}
    stateful = {name for name in needed if re.match(r"fn \w+\(state:mutbuf(?:,|\))", functions[name])}
    output = []
    for name in sorted(needed):
        lines = functions[name].splitlines()
        if name not in stateful:
            output.append("\n".join(lines))
            continue
        blocks = {}
        for line in lines:
            found = re.fullmatch(r"block (\w+)\((.*)\)", line)
            if found:
                block_name, raw = found.groups()
                params = parameters(raw)
                blocks[block_name] = params[0][0] if params and params[0][1] == "mutbuf" else None
        entry = re.search(r" entry\((\w+)\)$", lines[0]).group(1)
        lines[0] = lines[0].replace("state:mutbuf", "state:mutbuf," + entry + "___arena_base:usize," + entry + "___arena_size:usize", 1)
        state, origin, extent, serial = None, None, None, 0
        transformed = [lines[0]]
        for line in lines[1:]:
            found = re.fullmatch(r"block (\w+)\((.*)\)", line)
            if found:
                block_name, raw = found.groups()
                state = blocks[block_name]
                origin, extent = block_name + "___arena_base", block_name + "___arena_size"
                if state:
                    params = parameters(raw)
                    params[1:1] = [(origin, "usize"), (extent, "usize")]
                    line = "block " + block_name + "(" + ",".join(k + ":" + v for k, v in params) + ")"
                transformed.append(line)
                continue
            if line.startswith("  jump ") or line.startswith("  branch "):
                def edge(match):
                    target, raw = match.groups()
                    args = raw.split(",") if raw else []
                    if blocks[target]:
                        if not state or not args or args[0] != state:
                            raise ValueError("unexpected state provenance on " + name + " -> " + target)
                        args[1:1] = [origin, extent]
                    return target + "(" + ",".join(args) + ")"
                line = re.sub(r"(\w+)\(([^()]*)\)", edge, line)
            operation = re.fullmatch(r"(  .+? = )(buffer\.len|buffer\.load|buffer\.store|call)\(([^()]*)\)(.*)", line)
            if operation and state:
                left, opcode, raw, attrs = operation.groups()
                args = raw.split(",") if raw else []
                if opcode == "buffer.len" and args == [state]:
                    serial += 1
                    zero = "arena_zero_" + str(serial)
                    transformed.append('  ' + zero + ':usize = const() {"value":0}')
                    line = left + "int.add.wrap(" + extent + "," + zero + ")"
                elif args and args[0] == state:
                    target = re.search(r'"function":"(\w+)"', attrs) if opcode == "call" else None
                    if target and target.group(1) in stateful:
                        args[1:1] = [origin, extent]
                    elif opcode in ("buffer.load", "buffer.store") or target and target.group(1) in (
                            "pc_wake_support_turn_read", "pc_wake_support_turn_write"):
                        serial += 1
                        absolute = "arena_offset_" + str(serial)
                        transformed.append("  " + absolute + ":usize = int.add.wrap(" + origin + "," + args[1] + ")")
                        args[1] = absolute
                    line = left + opcode + "(" + ",".join(args) + ")" + attrs
                elif opcode == "call":
                    target = re.search(r'"function":"(\w+)"', attrs)
                    if target and target.group(1) in stateful:
                        raise ValueError("unexpected state descriptor in " + name)
            transformed.append(line)
        output.append("\n".join(transformed))
    combined = "\n\n".join(output)
    for original, replacement in names.items():
        combined = re.sub(r"\b" + original + r"\b", replacement, combined)
    return combined + "\n"


def generate():
    template = (HERE / "start_full.hia.in").read_text()
    closure = arena_closure()
    inputs = template + closure + (HERE / "wake_support.hia").read_text()
    signatures = {m.group(1): m.group(2).split(",") for m in
                  re.finditer(r"^fn (\w+)\([^\n]*?\) -> \(([^)]*)\)", inputs, re.M)}
    kernel = normalize(template, signatures)
    return "hia-asm.v1 hepta.hia.program.v8 pipecat_full_start\n\n" + kernel + "\n" + closure


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    path = HERE / "start_full.hia"
    source = generate()
    if args.check:
        if path.read_text() != source:
            raise SystemExit("full-start generated HIA is stale")
    else:
        path.write_text(source)


if __name__ == "__main__":
    main()
