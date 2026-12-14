#!/usr/bin/env python3
"""Compose a bounded native controller with complete ordered start policies.

Only reachable frozen HIA function bodies are copied. The three custom-start
adaptations remove implicit starts and always observe proposed starts, exactly
where the original Rust controller branches on start_strategies.is_some().
"""
from __future__ import annotations

import argparse
import importlib.util
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
INPUTS = ["controller.hia", "start_full.hia", "wake_support.hia", "wake_unicode.hia", "../protocol/utf8.hia"]


def functions(source):
    return {m.group(1): m.group(0) for m in
            re.finditer(r"^fn (\w+)\([^\n]*\n.*?^end$", source, re.M | re.S)}


def replace_once(source, before, after):
    if source.count(before) != 1:
        raise ValueError("frozen controller adaptation no longer has exactly one match")
    return source.replace(before, after, 1)


def generate():
    available = {}
    for relative in INPUTS:
        for name, source in functions((HERE / relative).read_text()).items():
            if name in available:
                raise ValueError("duplicate native source function: " + name)
            available[name] = source

    speaking = replace_once(available["pc_turn_on_speaking"],
        '  event:u32 = call(state,emit) {"function":"pc_turn_start_inner"}',
        '  event:u32 = const() {"value":0}')
    available["pc_cs_on_speaking"] = speaking.replace("fn pc_turn_on_speaking(", "fn pc_cs_on_speaking(", 1)

    transcript = available["pc_turn_on_transcript"]
    before = transcript.partition("block active(")[0]
    after = ('fn pc_cs_on_transcript(state:mutbuf,finalized:bool,interim:bool) -> (u32) effects(read,write,trap) entry(entry)\n'
             'block entry(state:mutbuf,finalized:bool,interim:bool)\n'
             '  event_none:u32 = const() {"value":0}\n'
             '  jump active(state,finalized,interim,event_none)\n')
    available["pc_cs_on_transcript"] = replace_once(transcript, before, after)

    dispatch = available["pc_turn_event_inner"].replace("fn pc_turn_event_inner(", "fn pc_cs_event_inner(", 1)
    dispatch = dispatch.replace('"function":"pc_turn_on_speaking"', '"function":"pc_cs_on_speaking"')
    dispatch = dispatch.replace('"function":"pc_turn_on_transcript"', '"function":"pc_cs_on_transcript"')
    dispatch = replace_once(dispatch,
        "  branch resolve__resolve proposal_kind(resolve__r_state,resolve__r_start) none()",
        "  resolve__allow:bool = bool.or(resolve__resolve,resolve__r_start)\n"
        "  branch resolve__allow proposal_kind(resolve__r_state,resolve__r_start) none()")
    available["pc_cs_event_inner"] = dispatch

    model = available["pc_turn_mark_model_complete"].replace("fn pc_turn_mark_model_complete(", "fn pc_cs_mark_inner(", 1)
    model = replace_once(model,
        '  advance__result:u32 = call(advance__a_state) {"function":"pc_turn_advance_inner"}',
        '  advance__result:u32 = const() {"value":0}')
    available["pc_cs_mark_inner"] = model

    template = (HERE / "controller_start.hia.in").read_text()
    authored = functions(template)
    if set(authored) & set(available):
        raise ValueError("authored kernel shadows a frozen native function")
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
    output = "hia-asm.v1 hepta.hia.program.v8 pipecat_controller_start\n\n"
    output += "\n\n".join(available[name] for name in sorted(needed)) + "\n"
    if len(output.splitlines()) > 16384:
        raise ValueError("native controller composition exceeds compiler source-line bound")
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    path = HERE / "controller_start.hia"
    source = generate()
    if args.check:
        if path.read_text() != source:
            raise SystemExit("native controller-start composition is stale")
    else:
        path.write_text(source)


if __name__ == "__main__":
    main()
