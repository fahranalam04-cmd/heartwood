#!/usr/bin/env python3
"""Check that every number RESUME_BULLETS.md claims is the number a report holds.

A footnote cites a report key as `reports/<file>.json:<path>`, where <path> is keys
joined by dots, with [n] for a list index and [*] for every element. A citation
followed by "= <number>" asserts that value (commas allowed; the report's value is
rounded to as many decimals as the cited number has; with [*], every element must
match). A citation without "=" asserts only that the key exists. The check fails when:

  - a cited report or key does not exist, or a cited value does not match;
  - a bullet has no footnote, or its footnote cites no report key;
  - a number in a bullet's text does not appear, as written, in its footnote (so a
    figure cannot be changed in the bullet without touching the footnote that sources it).

    scripts/check-doc-numbers.py              check RESUME_BULLETS.md
    scripts/check-doc-numbers.py --self-test  show the check fails on planted errors

scripts/test.sh runs both. The self-test is the checker's negative control: it plants a
wrong value, a missing key, an unsourced number and a bullet without a citation into a
copy of the file, and requires each to be reported.
"""
import json
import pathlib
import re
import sys

root = pathlib.Path(__file__).resolve().parent.parent
CITE = re.compile(r"`reports/([\w.-]+\.json):([^`\s]+)`(?:\s*=\s*(-?[\d,]*\d(?:\.\d+)?))?")
NUMBER = re.compile(r"(?<![\w.])\d[\d,]*(?:\.\d+)?")
BULLET = re.compile(r"^(\d+)\. (.*?)\[\^([\w-]+)\]\s*$", re.S | re.M)


class Missing(Exception):
    pass


def resolve(node, path):
    """All values at a dotted path with [n] and [*] steps."""
    nodes = [node]
    for part in re.findall(r"[^.\[\]]+|\[[^\]]*\]", path):
        out = []
        for n in nodes:
            if part.startswith("["):
                idx = part[1:-1]
                if not isinstance(n, list):
                    raise Missing(f"{part} on a non-list")
                if idx == "*":
                    out.extend(n)
                elif idx.isdigit() and int(idx) < len(n):
                    out.append(n[int(idx)])
                else:
                    raise Missing(f"no element {part}")
            else:
                if not isinstance(n, dict) or part not in n:
                    raise Missing(f"no key {part!r}")
                out.append(n[part])
        nodes = out
    if not nodes:
        raise Missing("the path selects nothing")
    return nodes


def matches(value, cited):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    text = cited.replace(",", "")
    decimals = len(text.split(".")[1]) if "." in text else 0
    return round(float(value), decimals) == float(text)


def bullets_and_notes(text):
    notes = {}
    for m in re.finditer(r"^\[\^([\w-]+)\]: (.*)$", text, re.M):
        notes[m.group(1)] = m.group(2)
    body = text.split("\n[^", 1)[0]
    items = []
    for section in ("## Primary", "## Alternates"):
        start = body.index(section)
        rest = body[start + len(section):]
        end = rest.find("\n## ")
        block = rest if end < 0 else rest[:end]
        for m in BULLET.finditer(block):
            items.append((int(m.group(1)), " ".join(m.group(2).split()), m.group(3)))
    return items, notes


def check(text, reports):
    errors, cited = [], 0
    items, notes = bullets_and_notes(text)
    if len(items) != 8:
        errors.append(f"expected 8 bullets (4 primary, 4 alternates), found {len(items)}")
    for number, bullet, ref in items:
        note = notes.get(ref)
        if note is None:
            errors.append(f"bullet {number}: footnote [^{ref}] is missing")
            continue
        cites = list(CITE.finditer(note))
        if not cites:
            errors.append(f"bullet {number}: footnote [^{ref}] cites no report key")
        for n in NUMBER.findall(bullet.replace("**", "")):
            if not re.search(r"(?<![\w.])" + re.escape(n) + r"(?![\d])", note):
                errors.append(f"bullet {number}: {n} is not in its footnote [^{ref}]")
    for ref, note in notes.items():
        for m in CITE.finditer(note):
            cited += 1
            name, path, value = m.group(1), m.group(2), m.group(3)
            where = f"[^{ref}] reports/{name}:{path}"
            if name not in reports:
                errors.append(f"{where}: no such report")
                continue
            try:
                found = resolve(reports[name], path)
            except Missing as e:
                errors.append(f"{where}: {e}")
                continue
            if value is not None:
                bad = [v for v in found if not matches(v, value)]
                if bad:
                    errors.append(f"{where}: cited {value}, the report has {bad[0]!r}")
    if cited == 0:
        errors.append("no report key cited anywhere: the check would pass vacuously")
    return errors, cited


def load_reports():
    return {p.name: json.loads(p.read_text(encoding="utf-8")) for p in (root / "reports").glob("*.json")}


def self_test(text, reports):
    """Each planted error must be reported; a checker that never fails proves nothing."""
    first = next(CITE.finditer(text[text.index("\n[^"):]))
    offset = text.index("\n[^")
    value_cite = next(m for m in CITE.finditer(text[offset:]) if m.group(3))
    vs, ve = offset + value_cite.start(3), offset + value_cite.end(3)
    wrong = str(int(value_cite.group(3).replace(",", "").split(".")[0]) + 7)
    ks, ke = offset + first.start(2), offset + first.end(2)
    bullet = BULLET.search(text, text.index("## Primary"))
    # Each plant, and the error it must produce (not merely some error).
    plants = {
        "a cited value changed": (text[:vs] + wrong + text[ve:], "the report has"),
        "a cited key renamed": (text[:ks] + first.group(2) + "_renamed" + text[ke:], "no key"),
        "a number in a bullet with no source": (
            text[:bullet.start(2)] + "Measured 31,337 things; " + text[bullet.start(2):], "31,337 is not in its footnote"),
        "a bullet without a citation": (re.sub(r"\[\^([\w-]+)\]\s*$", "", text, count=1, flags=re.M), "expected 8 bullets"),
    }
    failures = 0
    for what, (planted, expected) in plants.items():
        errors, _ = check(planted, reports)
        hit = [e for e in errors if expected in e]
        failures += not hit
        print(f"self-test: {what}: " + (f"caught ({hit[0]})" if hit else f"MISSED (errors: {errors})"))
    return failures


def main():
    text = (root / "RESUME_BULLETS.md").read_text(encoding="utf-8").replace("\r\n", "\n")
    reports = load_reports()
    if "--self-test" in sys.argv:
        sys.exit(1 if self_test(text, reports) else 0)
    errors, cited = check(text, reports)
    for e in errors:
        print("RESUME_BULLETS.md:", e)
    if errors:
        sys.exit(1)
    print(f"RESUME_BULLETS.md: {cited} report keys cited, every value matches, every bullet number sourced")


if __name__ == "__main__":
    main()
