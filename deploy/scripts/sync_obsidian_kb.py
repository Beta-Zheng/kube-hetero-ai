"""Sync docs/kb/, docs/charts/, and docs/grafana/ into the Obsidian vault.

- Copies docs/kb/ -> <vault>/01-项目/kube-hetero-ai/
- Copies docs/charts/ -> <vault>/01-项目/kube-hetero-ai/assets/charts/
- Copies docs/grafana/ -> <vault>/01-项目/kube-hetero-ai/assets/grafana/
- Rewrites image links pointing to repo docs/charts/ or docs/grafana/ in the
  synced Obsidian Markdown files to vault-relative ./assets/... paths so
  Obsidian renders them directly in-vault.
"""

from __future__ import annotations

import argparse
import os
import pathlib
import re
import shutil

DEFAULT_VAULT_TARGET = pathlib.Path(
    r"C:\Users\charm\OneDrive\obs_repo\charming\01-项目\kube-hetero-ai"
)
REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
KB_DIR = REPO_ROOT / "docs" / "kb"
CHARTS_DIR = REPO_ROOT / "docs" / "charts"
GRAFANA_DIR = REPO_ROOT / "docs" / "grafana"


def copy_tree(src: pathlib.Path, dst: pathlib.Path) -> int:
    if not src.exists():
        return 0
    dst.mkdir(parents=True, exist_ok=True)
    count = 0
    for item in src.rglob("*"):
        rel = item.relative_to(src)
        target = dst / rel
        if item.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(item, target)
            count += 1
    return count


def rewrite_asset_links(vault_root: pathlib.Path) -> int:
    """Point docs/charts/ and docs/grafana/ file:/// links to vault-local assets/."""
    pattern = re.compile(
        r"\[([^\]]+)\]\(file:///g:/[^)]+/docs/(charts|grafana)/([^)#]+)\)"
    )
    updated = 0
    for md in vault_root.rglob("*.md"):
        txt = md.read_text(encoding="utf-8")

        def repl(m: re.Match[str]) -> str:
            label, folder, fname = m.group(1), m.group(2), m.group(3)
            asset_path = vault_root / "assets" / folder / fname
            rel = os.path.relpath(asset_path, md.parent).replace("\\", "/")
            if not rel.startswith("."):
                rel = "./" + rel
            return f"![{label}]({rel})"

        new_txt = pattern.sub(repl, txt)
        if new_txt != txt:
            md.write_text(new_txt, encoding="utf-8")
            updated += 1
    return updated


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync KubeHetero-AI KB & assets to Obsidian.")
    parser.add_argument("--target", type=pathlib.Path, default=DEFAULT_VAULT_TARGET)
    args = parser.parse_args()

    target: pathlib.Path = args.target
    kb_files = copy_tree(KB_DIR, target)
    chart_files = copy_tree(CHARTS_DIR, target / "assets" / "charts")
    grafana_files = copy_tree(GRAFANA_DIR, target / "assets" / "grafana")
    rewritten = rewrite_asset_links(target)

    print(
        f"[sync-obsidian] kb={kb_files} charts={chart_files} grafana={grafana_files} "
        f"rewritten_md={rewritten} -> {target}"
    )


if __name__ == "__main__":
    main()
