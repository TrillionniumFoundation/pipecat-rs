#!/usr/bin/env python3
"""Compose native full-start/custom-stop controller without hosted callbacks."""
from __future__ import annotations

import argparse
import importlib.util
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent


def functions(source):
    return {m.group(1): m.group(0) for m in
            re.finditer(r"^fn (\w+)\([^\n]*\n.*?^end$", source, re.M | re.S)}


def replace_once(source, before, after):
    if source.count(before) != 1:
        raise ValueError("closed source adaptation no longer matches exactly once")
    return source.replace(before, after, 1)


def propagated_parameter(source, position):
    """Follow one descriptor through SSA block arguments without creating slices."""
    signature = re.match(r"fn \w+\(([^)]*)\)", source)
    seed = signature.group(1).split(",")[position].split(":")[0]
    headers = {m.group(1): [p.split(":")[0] for p in m.group(2).split(",") if p]
               for m in re.finditer(r"^block (\w+)\(([^)]*)\)", source, re.M)}
    edges = []
    for line in source.splitlines():
        if line.strip().startswith(("jump ", "branch ")):
            edges.extend((target, args.split(",") if args else []) for target, args in
                         re.findall(r"(\w+)\(([^)]*)\)", line))
    marked = {seed}
    while True:
        previous = len(marked)
        for target, arguments in edges:
            if len(arguments) != len(headers[target]):
                raise ValueError("invalid frozen SSA edge")
            marked.update(parameter for parameter, argument in zip(headers[target], arguments)
                          if argument in marked)
        if len(marked) == previous:
            return marked


def mutable_request(source, name):
    marked = propagated_parameter(source, 0)
    for value in marked:
        source = re.sub(r"\b" + value + r":readbuf\b", value + ":mutbuf", source)
    def call(match):
        result, arguments, target = match.groups()
        values = arguments.split(",")
        if values[0] in marked:
            if target == "ts_read64":
                target = "ts_load64"
            elif target == "ts_process_entry":
                target = "pc_cc_stop_process_entry"
            else:
                raise ValueError("unrecognized frozen request use: " + target)
        return result + "call(" + arguments + ') {"function":"' + target + '"}'
    source = re.sub(r'(\w+:\w+ = )call\(([^)]*)\) \{"function":"(\w+)"\}', call, source)
    return re.sub(r"^fn \w+\(", "fn " + name + "(", source, count=1)


def supplied_traits(source):
    marked = propagated_parameter(source, 1)
    for value in marked:
        source = re.sub(r"\b" + value + r":readbuf\b", value + ":u32", source)
    calls = 0
    def call(match):
        nonlocal calls
        result, value = match.groups()
        if value not in marked:
            raise ValueError("text traits source is not the carried descriptor")
        calls += 1
        return result + "bit.or(" + value + "," + value + ")"
    source = re.sub(r'(\w+:u32 = )call\((\w+)\) \{"function":"ts_text_traits"\}', call, source)
    if calls != 1:
        raise ValueError("expected exactly one native text decoding site")
    return source


def carry_stops(source):
    """Add an unchanged stop-state descriptor to every existing control edge."""
    block = re.search(r"entry\((\w+)\)", source).group(1)
    lines = []
    for line in source.splitlines():
        if line.startswith("fn "):
            line = re.sub(r"\) ->", "," + block + "__cc_stops:mutbuf) ->", line, count=1)
        elif line.startswith("block "):
            block = re.match(r"block (\w+)\(", line).group(1)
            line = line[:-1] + ("," if not line.endswith("()") else "") + block + "__cc_stops:mutbuf)"
        elif line.strip().startswith(("jump ", "branch ")):
            value = block + "__cc_stops"
            line = re.sub(r"(\w+)\(([^)]*)\)",
                          lambda m: m[1] + "(" + m[2] + ("," if m[2] else "") + value + ")", line)
        lines.append(line)
    return "\n".join(lines)


def generate():
    available = {}
    for relative in ["controller_start.hia", "../core/turn_stop.hia"]:
        for name, source in functions((HERE / relative).read_text()).items():
            if name in available:
                raise ValueError("duplicate native source: " + name)
            available[name] = source
    available["pc_cc_stop_process_entry"] = mutable_request(available["ts_process_entry"], "pc_cc_stop_process_entry")
    available["pc_cc_stop_step"] = supplied_traits(mutable_request(available["turn_stop_step"], "pc_cc_stop_step"))
    dispatch = carry_stops(available["pc_cs_event_inner"])
    dispatch = dispatch.replace("fn pc_cs_event_inner(", "fn pc_cc_event_inner(", 1)
    dispatch = replace_once(dispatch,
        "  resolve__resolve:bool = compare.ne(resolve__value,resolve__zero)",
        '  resolve__resolve:bool = call(resolve__cc_stops) {"function":"pc_cc_stop_resolves"}')
    available["pc_cc_event_inner"] = dispatch

    template = (HERE / "controller_custom.hia.in").read_text()
    authored = functions(template)
    if set(authored) & set(available):
        raise ValueError("authored custom controller shadows a frozen source")
    available.update(authored)
    signatures = {m.group(1): m.group(2).split(",") for m in re.finditer(
        r"^fn (\w+)\([^\n]*?\) -> \(([^)]*)\)", "\n".join(available.values()), re.M)}
    spec = importlib.util.spec_from_file_location("start_full_author", HERE / "generate_start_full.py")
    author = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(author)
    available.update(functions(author.normalize(template, signatures)))
    needed, pending = set(authored), list(authored)
    while pending:
        current = pending.pop()
        for target in re.findall(r'"function":"(\w+)"', available[current]):
            if target not in available:
                raise ValueError("unresolved native call: " + target)
            if target not in needed:
                needed.add(target)
                pending.append(target)
    output = "hia-asm.v1 hepta.hia.program.v8 pipecat_controller_custom\n\n"
    output += "\n\n".join(available[name] for name in sorted(needed)) + "\n"
    if len(output.splitlines()) > 16384 or len(output.encode()) > 1048576:
        raise ValueError("native controller composition exceeds compiler source bound")
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    path = HERE / "controller_custom.hia"
    source = generate()
    if args.check:
        if path.read_text() != source:
            raise SystemExit("native custom-controller composition is stale")
    else:
        path.write_text(source)


if __name__ == "__main__":
    main()

