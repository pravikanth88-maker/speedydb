"""
Headless-Chromium check of webgpu_proto.html (WebGPU on a software adapter).
Runs the page's own bench, which compares every GPU result against a CPU reference,
and fails if counts differ or SUM error is not tiny.

    pip install playwright && playwright install --with-deps chromium
    python tests/browser_webgpu_check.py
"""

import re
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

PAGE = (Path(__file__).resolve().parent.parent / "webgpu_proto.html").as_uri()
FLAG_SETS = [
    ["--enable-unsafe-webgpu", "--use-webgpu-adapter=swiftshader", "--enable-features=Vulkan"],
    ["--enable-unsafe-webgpu", "--enable-features=Vulkan", "--use-vulkan=native", "--use-angle=vulkan"],
]


def main() -> int:
    with sync_playwright() as p:
        for flags in FLAG_SETS:
            browser = p.chromium.launch(args=flags)
            page = browser.new_page()
            errors = []
            page.on("pageerror", lambda e: errors.append(str(e)))
            page.goto(PAGE)
            try:
                page.wait_for_function("document.getElementById('gpuBadge').textContent !== 'Checking WebGPU...'", timeout=30_000)
            except Exception:
                pass
            badge = page.inner_text("#gpuBadge")
            if "Ready" not in badge:
                print(f"flags {flags}: {badge}")
                browser.close()
                continue
            page.wait_for_function("document.getElementById('statMatched').textContent !== '-'", timeout=120_000)
            page.click("#runBench")
            page.wait_for_function("document.getElementById('benchOut').textContent.includes('Query C')", timeout=300_000)
            out = page.inner_text("#benchOut")
            print(f"flags {flags}\n{out}")
            browser.close()
            if errors:
                print("page errors:", errors)
                return 1
            if "DIFFER" in out:
                return 1
            errs = [float(x) for x in re.findall(r"max SUM rel err ([0-9.e+-]+)", out)]
            if len(errs) != 3 or max(errs) > 1e-9:
                return 1
            print("OK: browser GPU results match the CPU reference")
            return 0
    print("No WebGPU adapter available in headless Chromium")
    return 2


if __name__ == "__main__":
    sys.exit(main())
