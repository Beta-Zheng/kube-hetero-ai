#!/usr/bin/env python3
"""Pack verified docs/kb/ knowledge base and benchmark summaries into a single
Google NotebookLM-ready Markdown bundle at docs/kb/04-导出与沙盒/notebook-pack.md.
"""

from __future__ import annotations

import json
import re
import subprocess
from datetime import date
from pathlib import Path
from typing import Iterable, List, Tuple

ROOT = Path(__file__).resolve().parents[2]
KB_DIR = ROOT / "docs" / "kb"
RESULTS_DIR = ROOT / "benchmark" / "results"
OUTPUT_PATH = KB_DIR / "04-导出与沙盒" / "notebook-pack.md"

FRONTMATTER_RE = re.compile(r"\A---\r?\n(.*?)\r?\n---\r?\n?", re.DOTALL)


def git_short_hash() -> str:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=ROOT,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        return out or "unknown"
    except Exception:
        return "unknown"


def strip_frontmatter(text: str) -> Tuple[str, str]:
    """Return (frontmatter_yaml, body_without_frontmatter)."""
    m = FRONTMATTER_RE.match(text)
    if not m:
        return "", text.strip()
    return m.group(1), text[m.end() :].strip()


def extract_status(fm: str) -> str:
    for line in fm.splitlines():
        m = re.match(r"^\s*status\s*:\s*(.+?)\s*$", line)
        if m:
            return m.group(1).strip("\"'").lower()
    return ""


def extract_source_files(fm: str) -> List[str]:
    files: List[str] = []
    in_sources = False
    for line in fm.splitlines():
        if re.match(r"^\s*source_files\s*:", line):
            in_sources = True
            continue
        if in_sources:
            m = re.match(r"^\s*-\s*(.+?)\s*$", line)
            if m:
                files.append(m.group(1).strip("\"'"))
            elif line.strip() and not line.startswith(" "):
                in_sources = False
    return files


def iter_kb_documents() -> Iterable[Path]:
    ordered_dirs = [
        KB_DIR / "00-项目总览.md",
        KB_DIR / "01-验证与审计",
        KB_DIR / "02-核心专题",
        KB_DIR / "03-决策与排错",
    ]
    for item in ordered_dirs:
        if item.is_file():
            yield item
        elif item.is_dir():
            for md in sorted(item.glob("*.md")):
                yield md


def summarize_benchmark_results() -> str:
    if not RESULTS_DIR.exists():
        return "_未发现 `benchmark/results/` 目录。_\n"

    lines: List[str] = [
        "# Benchmark 实验数据核心摘要（`benchmark/results/`）",
        "",
        "> 以下数据直接提取自仓库内真实保留的 JSON 实验结果文件，未做插值或改写。",
        "",
    ]
    for json_path in sorted(RESULTS_DIR.glob("*.json")):
        try:
            data = json.loads(json_path.read_text(encoding="utf-8"))
        except Exception as exc:
            lines.append(f"- `{json_path.name}`: 解析失败 ({exc})")
            continue
        lines.append(f"## `{json_path.relative_to(ROOT).as_posix()}`")
        lines.append("")
        if isinstance(data, dict):
            compact = {
                k: v
                for k, v in data.items()
                if isinstance(v, (str, int, float, bool)) or (isinstance(v, list) and len(v) <= 8)
            }
            if compact:
                lines.append("```json")
                lines.append(json.dumps(compact, ensure_ascii=False, indent=2))
                lines.append("```")
            else:
                lines.append(f"- Top-level keys: `{', '.join(list(data.keys())[:15])}`")
        elif isinstance(data, list):
            lines.append(f"- Records count: `{len(data)}`")
            if data and isinstance(data[0], dict):
                lines.append(f"- Sample keys: `{', '.join(list(data[0].keys())[:12])}`")
        lines.append("")
    return "\n".join(lines).strip()


def clean_body(body: str) -> str:
    # Collapse 3+ consecutive blank lines into 2
    return re.sub(r"\n{3,}", "\n\n", body).strip()


def build_pack() -> str:
    commit = git_short_hash()
    today = date.today().isoformat()
    sections: List[str] = []
    source_paths: List[str] = []

    for doc in iter_kb_documents():
        raw = doc.read_text(encoding="utf-8")
        fm, body = strip_frontmatter(raw)
        rel_doc = doc.relative_to(ROOT).as_posix()
        if extract_status(fm) == "wip":
            print(f"[kb-pack] Skipped status=wip: {rel_doc}")
            continue
        source_paths.append(rel_doc)
        src_files = extract_source_files(fm)
        header_meta = f"> **文档来源**: `{rel_doc}`"
        if src_files:
            header_meta += " | **关联源码**: " + ", ".join(f"`{s}`" for s in src_files)
        sections.append(f"{header_meta}\n\n{clean_body(body)}")

    sections.append(summarize_benchmark_results())

    frontmatter = "\n".join(
        [
            "---",
            "type: export-pack",
            'project: "kube-hetero-ai"',
            f'verified_commit: "{commit}"',
            f'updated: "{today}"',
            "sources:",
            *[f"  - {p}" for p in source_paths],
            "---",
        ]
    )

    intro = (
        "# KubeHetero-AI 知识库导出合集（Google NotebookLM Pack）\n\n"
        f"- **基准提交**：`{commit}`\n"
        f"- **生成日期**：`{today}`\n"
        "- **说明**：本文件由 `deploy/scripts/pack_notebook_kb.py` 自动汇总 `docs/kb/` 已验证文档与 `benchmark/results/` 实验摘要，剥离重复 Frontmatter 并保留源码锚点。\n"
    )

    return frontmatter + "\n\n" + intro + "\n\n---\n\n" + "\n\n---\n\n".join(sections) + "\n"


def main() -> None:
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    content = build_pack()
    OUTPUT_PATH.write_text(content, encoding="utf-8")
    print(f"[kb-pack] Wrote {OUTPUT_PATH.relative_to(ROOT).as_posix()} ({len(content)} bytes)")


if __name__ == "__main__":
    main()
