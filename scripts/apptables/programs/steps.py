"""Runs a test's steps one by one: one that fails is told, and the others still run."""
import sys
import traceback

STEPS = []


def step(f):
    STEPS.append(f)
    return f


def run():
    bad = 0
    for f in STEPS:
        try:
            f()
            print("  ok  ", f.__name__)
        except Exception as e:  # noqa: BLE001
            bad += 1
            at = [x for x in traceback.extract_tb(e.__traceback__) if x.filename == sys.argv[0] or x.filename.endswith(("sa.py", "dj.py"))]
            print("  FAIL", f.__name__, f"line {at[-1].lineno}" if at else "", type(e).__name__, str(e).replace("\n", " ")[:3000])
    print(f"{len(STEPS) - bad} of {len(STEPS)} pass")
    sys.exit(bad > 0)
