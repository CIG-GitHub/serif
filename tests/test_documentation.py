"""Run published examples directly from the checkout against the installed Serif."""

import doctest
import importlib
import re
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
PYTHON = re.compile(r"^```python\n(.*?)^```$", re.MULTILINE | re.DOTALL)
OUTPUT = re.compile(r"\s*```text\n(.*?)^```$", re.MULTILINE | re.DOTALL)


@pytest.fixture(autouse=True)
def scratch_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)


def examples(path):
    page = path.read_text(encoding="utf-8")
    blocks = list(PYTHON.finditer(page))
    assert blocks, f"No Python examples in {path}"
    for block in blocks:
        # Preserve Markdown line numbers in tracebacks.
        line = page.count("\n", 0, block.start(1))
        code = compile("\n" * line + block[1], str(path), "exec")
        yield code, OUTPUT.match(page, block.end())


def run_session(page, capsys):
    session = {}
    for code, output in examples(page):
        exec(code, session)
        expected = output[1] if output else ""
        assert capsys.readouterr().out == expected, page.name
    return session


def test_readme(tmp_path, capsys):
    (tmp_path / "sales.csv").write_text("id,amount\n1,99\n2,100\n3,150\n")
    session = run_session(ROOT / "README.md", capsys)
    assert list(session["a"][session["a"] > 3]) == [4, 5]
    assert list(session["v"] + 1) == [11, None, 31]
    assert session["large_sales"].to_dict() == {"id": [2, 3], "amount": [100, 150]}


@pytest.mark.parametrize(
    "page", sorted((DOCS / "tutorials").glob("*.md")), ids=lambda p: p.name
)
def test_tutorial(page, capsys):
    run_session(page, capsys)


@pytest.mark.parametrize(
    "page",
    sorted(p for p in (DOCS / "reference").glob("*.md") if p.name != "README.md"),
    ids=lambda p: p.name,
)
def test_reference(page):
    for code, _ in examples(page):
        exec(code, {})


@pytest.mark.parametrize("name", ["table", "vector", "display", "io.csv"])
def test_docstrings(name, tmp_path):
    if name == "io.csv":
        (tmp_path / "data.csv").write_text("id,units\n1,2\n")
        (tmp_path / "data.tsv").write_text("id\tunits\n1\t2\n")
    module = importlib.import_module(f"serif.{name}")
    failures, attempted = doctest.testmod(module)
    assert attempted > 0
    assert failures == 0
