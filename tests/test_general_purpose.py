"""The engine must be general purpose: no benchmark's table, column or constant in engine code.

Scans the Rust sources with comments and test-only code left out. Tests, probes and bench/ may
name benchmark data; code that ships may not.
"""
import re
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src"
QUERIES = SRC.parent / "bench" / "queries" / "clickbench" / "datafusion.sql"
TEST_ONLY = {"tests.rs", "radix_probe.rs"}


def shipped_code(path):
    s = path.read_text(encoding="utf-8")
    cut = re.search(r"^#\[cfg\(test\)\]\s*\n\s*mod \w+ \{", s, re.M)  # test modules sit at the end of a file
    s = s[: cut.start()] if cut else s
    return re.sub(r"(?m)(^|\s)//.*$", "", s)


def banned():
    sql = QUERIES.read_text(encoding="utf-8")
    columns = set(re.findall(r'"([A-Z][A-Za-z]+)"', sql))
    # long numbers and searched words of the queries (short numbers are too common to mean anything)
    return columns | set(re.findall(r"\b\d{9,}\b", sql)) | {"%google%", "%Google%", "%.google.%"}


def test_no_benchmark_names_in_engine_code():
    names = banned()
    assert len(names) > 25, "the query file was not read as expected"
    word = re.compile("|".join(rf"(?<![A-Za-z0-9_]){re.escape(n)}(?![A-Za-z0-9_])" for n in sorted(names)))
    found = []
    for f in sorted(SRC.rglob("*.rs")):
        if f.name in TEST_ONLY:
            continue
        for lit in re.findall(r'"((?:[^"\\\n]|\\.)*)"', shipped_code(f)):
            # "hits" is also an ordinary word (cache hits): only as a table name
            if word.search(lit) or re.fullmatch(r"hits", lit) or re.search(r"(?i)\b(from|join)\s+hits\b", lit):
                found.append(f"{f.relative_to(SRC)}: \"{lit[:80]}\"")
    assert not found, "benchmark-specific text in engine code:\n" + "\n".join(found)
