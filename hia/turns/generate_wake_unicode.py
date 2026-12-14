#!/usr/bin/env python3
"""Emit native decision trees from pinned regex-syntax Unicode 16 data.

The Unicode input is data extracted from the exact regex-syntax 0.8.11 blobs
listed in data/unicode16.json. Cache corrections reproduce the deterministic
compiler profile pinned in data/regex_size_profile.json. Runtime lookup uses
generated HIA decisions; this script is only a reproducible build author.
"""
from __future__ import annotations

import argparse
from functools import lru_cache
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent


def groups(folds):
    """Group equal offsets at stride one or two, preserving all other scalars."""
    result = []
    at = 0
    while at < len(folds):
        lo, mapped = folds[at]
        delta = lo - mapped
        hi, step = lo, 1
        if at + 1 < len(folds):
            n, m = folds[at + 1]
            if n - lo in (1, 2) and n - m == delta:
                step = n - lo
        end = at + 1
        while end < len(folds):
            n, m = folds[end]
            if n - hi != step or n - m != delta:
                break
            hi = n
            end += 1
        result.append((lo, hi, step, delta))
        at = end
    return result


def tree(name, ranges, folding=False):
    result_type = "u64" if folding else "bool"
    lines = [f"fn {name}(cp:u64) -> ({result_type}) effects() entry(entry)",
             "block entry(cp:u64)", f"  jump n{len(ranges) // 2}(cp)"]

    def destination(lo, hi, value):
        if lo >= hi:
            return f"identity({value})" if folding else "no()"
        return f"n{(lo + hi) // 2}({value})"

    def visit(lo, hi):
        if lo >= hi:
            return
        index = (lo + hi) // 2
        start, end, *extra = ranges[index]
        lines.extend([
            f"block n{index}(n{index}_cp:u64)",
            f'  n{index}_lo:u64 = const() {{"value":{start}}}',
            f"  n{index}_before:bool = compare.lt(n{index}_cp,n{index}_lo)",
            f"  branch n{index}_before {destination(lo, index, f'n{index}_cp')} u{index}(n{index}_cp)",
            f"block u{index}(u{index}_cp:u64)",
            f'  u{index}_hi:u64 = const() {{"value":{end}}}',
            f"  u{index}_inside:bool = compare.le(u{index}_cp,u{index}_hi)",
            f"  branch u{index}_inside " + (f"m{index}(u{index}_cp)" if folding else "yes()")
            + f" {destination(index + 1, hi, f'u{index}_cp')}",
        ])
        if folding:
            step, delta = extra
            lines.extend([f"block m{index}(m{index}_cp:u64)",
                          f'  m{index}_delta:u64 = const() {{"value":{delta}}}'])
            if step == 2 and start != end:
                lines.extend([
                    f'  m{index}_mask:u64 = const() {{"value":1}}',
                    f'  m{index}_expected:u64 = const() {{"value":{start & 1}}}',
                    f"  m{index}_parity:u64 = bit.and(m{index}_cp,m{index}_mask)",
                    f"  m{index}_matches:bool = compare.eq(m{index}_parity,m{index}_expected)",
                    f'  m{index}_zero:u64 = const() {{"value":0}}',
                    f"  m{index}_change:u64 = select(m{index}_matches,m{index}_delta,m{index}_zero)",
                    f"  m{index}_result:u64 = int.sub.wrap(m{index}_cp,m{index}_change)",
                ])
            else:
                lines.append(f"  m{index}_result:u64 = int.sub.wrap(m{index}_cp,m{index}_delta)")
            lines.append(f"  ret(m{index}_result)")
        visit(lo, index)
        visit(index + 1, hi)

    visit(0, len(ranges))
    if folding:
        lines.extend(["block identity(identity_cp:u64)", "  ret(identity_cp)"])
    else:
        lines.extend(["block yes()", '  yes_value:bool = const() {"value":true}', "  ret(yes_value)",
                      "block no()", '  no_value:bool = const() {"value":false}', "  ret(no_value)"])
    return "\n".join(lines + ["end", ""])


def literal_costs(folds):
    """Minimum 64-bit Thompson-builder costs before bounded-cache eviction.

    Each class owns fresh forward/suffix caches. Builder states cost 32 bytes,
    sparse transitions 8 bytes, and union edges 4 bytes. The reverse compiler
    shares equal UTF-8 prefixes and has a union plus an empty exit state. The
    forward compiler minimizes the range trie into sparse states. Every class
    has a reverse minimum at least its completely unshared forward-trie cost;
    unchanged literals cost 32 bytes per UTF-8 byte in either direction. Cache
    eviction cannot exceed that forward upper bound. Thus the reverse NFA
    controls admission for this particular anchored escaped-phrase grammar.

    Turkic I is replaced before regex parsing, so the two overridden scalars
    are not members of regex's ordinary I/i equivalence class.
    """
    classes = {}
    for cp, canonical in folds:
        if cp not in (0x130, 0x131):
            classes.setdefault(canonical, {canonical}).add(cp)
    result = []
    for canonical, members in sorted(classes.items()):
        tails = {}
        for cp in members:
            encoded = chr(cp).encode("utf-8")
            tails.setdefault(encoded[:-1], []).append(encoded[-1])
        sequences = []
        for prefix, tail in sorted(tails.items()):
            tail.sort()
            first = last = tail[0]
            for byte in tail[1:]:
                if byte == last + 1:
                    last = byte
                else:
                    sequences.append(tuple((b, b) for b in prefix) + ((first, last),))
                    first = last = byte
            sequences.append(tuple((b, b) for b in prefix) + ((first, last),))
        # No class spans an entire continuation-byte block. Consequently the
        # grouped final-byte ranges are precisely Utf8Sequences' output.
        if any(hi - lo >= 63 for seq in sequences for lo, hi in seq):
            raise ValueError("literal class needs a general UTF-8 range splitter")
        if max(members) < 128:
            forward = reverse = 64 + 8 * len(sequences)
        else:
            prefixes = {seq[:n] for seq in sequences for n in range(1, len(seq) + 1)}
            reverse = 64 + 32 * len(prefixes) + 4 * len(sequences)
            trie = {}
            for seq in sequences:
                node = trie
                for pair in seq:
                    node = node.setdefault(pair, {})
            def unshared(node):
                return 32 + 8 * len(node) + sum(unshared(child) for child in node.values()) if node else 0

            forward = 32 + unshared(trie)
        if forward > reverse:
            raise ValueError("the reverse NFA no longer dominates the forward NFA")
        result.append((canonical, reverse))
    return result


def cost_groups(rows):
    result, at = [], 0
    while at < len(rows):
        first, cost = rows[at]
        last, step = first, 1
        if at + 1 < len(rows):
            cp, value = rows[at + 1]
            if cp - first in (1, 2) and value == cost:
                step = cp - first
        end = at + 1
        while end < len(rows) and rows[end][0] - last == step and rows[end][1] == cost:
            last = rows[end][0]
            end += 1
        result.append((first, last, step, cost))
        at = end
    return result


def cost_tree(rows):
    lines = ["fn pc_wake_literal_cost(cp:u64) -> (u64) effects() entry(entry)",
             "block entry(cp:u64)",
             '  canonical:u64 = call(cp) {"function":"pc_wake_simple_fold"}',
             f"  jump n{len(rows) // 2}(canonical)"]

    def destination(lo, hi, cp):
        return f"literal({cp})" if lo >= hi else f"n{(lo + hi) // 2}({cp})"

    def visit(lo, hi):
        if lo >= hi:
            return
        index = (lo + hi) // 2
        first, last, step, cost = rows[index]
        lines.extend([
            f"block n{index}(n{index}_cp:u64)",
            f'  n{index}_first:u64 = const() {{"value":{first}}}',
            f"  n{index}_before:bool = compare.lt(n{index}_cp,n{index}_first)",
            f"  branch n{index}_before {destination(lo, index, f'n{index}_cp')} u{index}(n{index}_cp)",
            f"block u{index}(u{index}_cp:u64)",
            f'  u{index}_last:u64 = const() {{"value":{last}}}',
            f"  u{index}_inside:bool = compare.le(u{index}_cp,u{index}_last)",
            f"  branch u{index}_inside m{index}(u{index}_cp) {destination(index + 1, hi, f'u{index}_cp')}",
            f"block m{index}(m{index}_cp:u64)",
        ])
        if step == 2 and first != last:
            lines.extend([
                f'  m{index}_mask:u64 = const() {{"value":1}}',
                f'  m{index}_wanted:u64 = const() {{"value":{first & 1}}}',
                f"  m{index}_parity:u64 = bit.and(m{index}_cp,m{index}_mask)",
                f"  m{index}_matches:bool = compare.eq(m{index}_parity,m{index}_wanted)",
                f"  branch m{index}_matches v{index}() literal(m{index}_cp)",
                f"block v{index}()",
            ])
        lines.extend([f'  v{index}_cost:u64 = const() {{"value":{cost}}}', f"  ret(v{index}_cost)"])
        visit(lo, index)
        visit(index + 1, hi)

    visit(0, len(rows))
    lines.extend([
        "block literal(literal_cp:u64)",
        '  ascii:u64 = const() {"value":127}',
        '  two:u64 = const() {"value":2047}',
        '  three:u64 = const() {"value":65535}',
        '  c32:u64 = const() {"value":32}',
        '  c64:u64 = const() {"value":64}',
        '  c96:u64 = const() {"value":96}',
        '  c128:u64 = const() {"value":128}',
        "  one_byte:bool = compare.le(literal_cp,ascii)",
        "  two_bytes:bool = compare.le(literal_cp,two)",
        "  three_bytes:bool = compare.le(literal_cp,three)",
        "  larger:u64 = select(three_bytes,c96,c128)",
        "  multi:u64 = select(two_bytes,c64,larger)",
        "  result:u64 = select(one_byte,c32,multi)",
        "  ret(result)", "end", "",
    ])
    return "\n".join(lines)


def value_ranges(rows):
    """Coalesce adjacent equal values; absent keys retain the zero fallback."""
    result = []
    for key, value in sorted(rows):
        if result and result[-1][1] + 1 == key and result[-1][2] == value:
            result[-1] = (result[-1][0], key, value)
        else:
            result.append((key, key, value))
    return result


def value_tree(name, rows, folding=False):
    ranges = value_ranges(rows)
    values = {value: i for i, value in enumerate(sorted({0, *(v for _, _, v in ranges)}))}
    lines = [f"fn {name}(key:u64) -> (u64) effects() entry(entry)", "block entry(key:u64)"]
    key = "key"
    if folding:
        lines.append('  canonical:u64 = call(key) {"function":"pc_wake_simple_fold"}')
        key = "canonical"
    lines.append(f"  jump n{len(ranges) // 2}({key})")

    def destination(lo, hi, key):
        return f"v{values[0]}()" if lo >= hi else f"n{(lo + hi) // 2}({key})"

    def visit(lo, hi):
        if lo >= hi:
            return
        index = (lo + hi) // 2
        first, last, value = ranges[index]
        lines.extend([
            f"block n{index}(n{index}_key:u64)",
            f'  n{index}_first:u64 = const() {{"value":{first}}}',
            f"  n{index}_before:bool = compare.lt(n{index}_key,n{index}_first)",
            f"  branch n{index}_before {destination(lo, index, f'n{index}_key')} u{index}(n{index}_key)",
            f"block u{index}(u{index}_key:u64)",
            f'  u{index}_last:u64 = const() {{"value":{last}}}',
            f"  u{index}_inside:bool = compare.le(u{index}_key,u{index}_last)",
            f"  branch u{index}_inside v{values[value]}() {destination(index + 1, hi, f'u{index}_key')}",
        ])
        visit(lo, index)
        visit(index + 1, hi)

    visit(0, len(ranges))
    for value, index in values.items():
        lines.extend([f"block v{index}()", f'  v{index}_value:u64 = const() {{"value":{value}}}',
                      f"  ret(v{index}_value)"])
    return "\n".join(lines + ["end", ""])


def word_tree(ranges):
    pages = {}
    for lo, hi in ranges:
        for page in range(lo // 64, hi // 64 + 1):
            first = max(lo, page * 64) - page * 64
            last = min(hi, page * 64 + 63) - page * 64
            pages[page] = pages.get(page, 0) | (((1 << (last - first + 1)) - 1) << first)
    text = value_tree("pc_wake_word_page", pages.items())
    text += '''
fn pc_wake_word_char(cp:u64) -> (bool) effects(trap) entry(entry)
block entry(cp:u64)
  six:u64 = const() {"value":6}
  low:u64 = const() {"value":63}
  one:u64 = const() {"value":1}
  zero:u64 = const() {"value":0}
  page:u64 = int.shr.checked(cp,six)
  bits:u64 = call(page) {"function":"pc_wake_word_page"}
  index:u64 = bit.and(cp,low)
  shifted:u64 = int.shr.checked(bits,index)
  selected:u64 = bit.and(shifted,one)
  result:bool = compare.ne(selected,zero)
  ret(result)
end
'''
    return text


def utf8_sequences(members):
    tails = {}
    for cp in members:
        encoded = chr(cp).encode()
        tails.setdefault(encoded[:-1], []).append(encoded[-1])
    result = []
    for prefix, tail in sorted(tails.items()):
        tail.sort()
        first = last = tail[0]
        for byte in tail[1:]:
            if byte == last + 1:
                last = byte
            else:
                result.append(tuple((b, b) for b in prefix) + ((first, last),))
                first = last = byte
        result.append(tuple((b, b) for b in prefix) + ((first, last),))
    if any(hi - lo >= 63 for seq in result for lo, hi in seq):
        raise ValueError("a general UTF-8 range splitter is required")
    return result


@lru_cache(maxsize=1)
def cache_profiles(folds):
    """Exact Utf8SuffixMap FNV eviction at every reachable builder state ID.

    Admission already fails before a new class can start at state 2048: its
    2048 32-byte states and the pending look/match states exceed the 64KiB cap.
    A source reverse NFA has three unanchored-prefix states before any literal.
    Finite enumeration of 3..2047 therefore covers every admissible position.
    """
    mask, prime, initial = (1 << 64) - 1, 1099511628211, 14695981039346656037
    prefix_hash = [((initial ^ state) * prime) & mask for state in range(2080)]
    classes = {}
    for cp, canonical in folds:
        if cp not in (0x130, 0x131):
            classes.setdefault(canonical, {canonical}).add(cp)

    def profile(members):
        sequences = utf8_sequences(members)
        minimum = 2 + len({seq[:n] for seq in sequences for n in range(1, len(seq) + 1)})
        result = []
        for base in range(3, 2048):
            cache, state = {}, base + 2
            for sequence in sequences:
                previous = base + 1
                for low, high in sequence:
                    key = (previous, low, high)
                    hashed = ((((prefix_hash[previous] ^ low) * prime) & mask) ^ high) * prime & mask
                    slot = hashed % 1000
                    entry = cache.get(slot)
                    if entry is not None and entry[0] == key:
                        previous = entry[1]
                    else:
                        cache[slot] = (key, state)
                        previous, state = state, state + 1
            extra = state - base - minimum
            if extra:
                if not 0 < extra < 4:
                    raise ValueError("cache delta exceeds the two-bit encoding")
                result.append((base, extra))
        return tuple(result)

    profiles, class_ids = [()], []
    for canonical, members in sorted(classes.items()):
        if max(members) < 128:
            continue
        value = profile(members)
        if value:
            if value not in profiles:
                profiles.append(value)
            class_ids.append((canonical, profiles.index(value)))
    spaces = {9, 10, 11, 12, 13, 28, 29, 30, 31, 32, 133, 160, 5760,
              *range(8192, 8203), 8232, 8233, 8239, 8287, 12288}
    sequences = utf8_sequences(spaces)
    prefixes = {seq[:n] for seq in sequences for n in range(1, len(seq) + 1)}
    reverse_minimum = 64 + 32 * len(prefixes) + 4 * len(sequences)
    trie = {}
    for seq in sequences:
        node = trie
        for pair in seq:
            node = node.setdefault(pair, {})

    def unshared(node):
        return 32 + 8 * len(node) + sum(unshared(child) for child in node.values()) if node else 0

    if reverse_minimum != 680 or 32 + unshared(trie) > reverse_minimum:
        raise ValueError("whitespace reverse minimum no longer bounds its forward trie")
    gap = profile(spaces)
    if gap not in profiles:
        profiles.append(gap)
    gap_id = profiles.index(gap)
    bitmaps = {}
    for number, values in enumerate(profiles):
        for base, extra in values:
            key, index = (number << 7) | (base & 127), base >> 7
            bits = ((extra & 1) << index) | (((extra >> 1) & 1) << (index + 16))
            bitmaps[key] = bitmaps.get(key, 0) | bits
    return class_ids, sorted(bitmaps.items()), gap_id, tuple(profiles)


def cache_tree(folds):
    classes, bitmaps, gap_id, profiles = cache_profiles(tuple(map(tuple, folds)))
    text = value_tree("pc_wake_cache_profile", classes, folding=True)
    text += "\n" + value_tree("pc_wake_cache_bitmap", bitmaps)
    text += '''
fn pc_wake_cache_extra(profile:u64,base:u64) -> (u64) effects(trap) entry(entry)
block entry(profile:u64,base:u64)
  maximum:u64 = const() {"value":2048}
  max_profile:u64 = const() {"value":__PROFILE_MAX__}
  bounded:bool = compare.lt(base,maximum)
  known:bool = compare.le(profile,max_profile)
  valid:bool = bool.and(bounded,known)
  branch valid calculate(profile,base) invalid()
block calculate(calculate_profile:u64,calculate_base:u64)
  seven:u64 = const() {"value":7}
  low:u64 = const() {"value":127}
  one:u64 = const() {"value":1}
  two:u64 = const() {"value":2}
  sixteen:u64 = const() {"value":16}
  region:u64 = int.shl.checked(calculate_profile,seven)
  residue:u64 = bit.and(calculate_base,low)
  key:u64 = bit.or(region,residue)
  bits:u64 = call(key) {"function":"pc_wake_cache_bitmap"}
  block_number:u64 = int.shr.checked(calculate_base,seven)
  second:u64 = int.add.wrap(block_number,sixteen)
  low_shifted:u64 = int.shr.checked(bits,block_number)
  high_shifted:u64 = int.shr.checked(bits,second)
  low_bit:u64 = bit.and(low_shifted,one)
  high_bit:u64 = bit.and(high_shifted,one)
  high_value:u64 = int.mul.wrap(high_bit,two)
  result:u64 = int.add.wrap(low_bit,high_value)
  ret(result)
block invalid()
  zero:u64 = const() {"value":0}
  ret(zero)
end
'''
    text = text.replace("__PROFILE_MAX__", str(len(profiles) - 1))
    text += f'''
fn pc_wake_gap_extra(base:u64) -> (u64) effects(trap) entry(entry)
block entry(base:u64)
  profile:u64 = const() {{"value":{gap_id}}}
  result:u64 = call(profile,base) {{"function":"pc_wake_cache_extra"}}
  ret(result)
end
'''
    return text


def generate():
    data = json.loads((HERE / "data/unicode16.json").read_text())
    profile = json.loads((HERE / "data/regex_size_profile.json").read_text())
    expected = {"schema": "pipecat.hia.regex_size_profile.v1", "pointer_bits": 64,
                "versions": {"regex": "1.13.1", "regex-automata": "0.4.18", "regex-syntax": "0.8.11"},
                "builder_state_bytes": 32, "transition_bytes": 8, "state_id_bytes": 4,
                "forward_base": 160, "reverse_base": 176, "forward_gap": 464,
                "reverse_gap": 720, "limit": 65536,
                "reverse_suffix_cache_capacity": 1000, "fnv_prime": 1099511628211,
                "fnv_initial": 14695981039346656037, "first_class_state": 3,
                "exclusive_class_state_bound": 2048, "reverse_gap_states": 21}
    if any(profile.get(key) != value for key, value in expected.items()):
        raise ValueError("unexpected regex compiler size profile")
    if (data["schema"] != "pipecat.hia.unicode.v1" or data["unicode_version"] != "16.0.0"
            or data["tag"] != "regex-syntax-0.8.11" or not data["turkic_i_override"]):
        raise ValueError("unexpected Unicode table identity")
    folds = data["simple_fold"]
    if any(cp <= mapped or cp > 0x10FFFF for cp, mapped in folds):
        raise ValueError("fold mapping must decrease a Unicode scalar")
    ranges = data["word_ranges"]
    if any(lo > hi or lo < 0 or hi > 0x10FFFF for lo, hi in ranges):
        raise ValueError("invalid word interval")
    if any(ranges[i - 1][1] >= ranges[i][0] for i in range(1, len(ranges))):
        raise ValueError("word intervals must be disjoint and sorted")
    text = "hia-asm.v1 hepta.hia.program.v8 pipecat_wake_unicode\n\n"
    text += word_tree(ranges)
    text += "\n" + tree("pc_wake_simple_fold", groups(folds), folding=True)
    text += "\n" + cost_tree(cost_groups(literal_costs(folds)))
    text += "\n" + cache_tree(folds)
    return text


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    path = HERE / "wake_unicode.hia"
    text = generate()
    if args.check:
        if path.read_text() != text:
            raise SystemExit("generated wake Unicode HIA is stale")
    else:
        path.write_text(text)


if __name__ == "__main__":
    main()
