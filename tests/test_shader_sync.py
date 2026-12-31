"""The browser page embeds copies of the WGSL kernels; they must equal src/*.wgsl exactly."""

from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def embedded(html: str, const: str) -> str:
    start = html.index(f"const {const} = `") + len(f"const {const} = `")
    return html[start: html.index("`;", start)]


def test_browser_shaders_match_native():
    html = (ROOT / "webgpu_proto.html").read_text(encoding="utf-8")
    assert embedded(html, "WGSL_CUBE_SHADER") == (ROOT / "src" / "shader.wgsl").read_text(encoding="utf-8")
    assert embedded(html, "WGSL_REDUCE_SHADER") == (ROOT / "src" / "reduce.wgsl").read_text(encoding="utf-8")
