"""Verify untouched source files and generate environment-bound dashboard copies."""
import argparse
import hashlib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OLD_WORKSPACES = ("7405608721539387", "7405614729562253")
CATALOGS = ("maven_dev", "maven_test", "maven_prod")


def verify_sources():
    manifest = json.loads((ROOT / "dabs/source_manifest.json").read_text(encoding="utf-8"))
    for name, expected in manifest["files"].items():
        actual = hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
        if actual != expected:
            raise ValueError(f"Original ZIP source changed: {name}")
    return len(manifest["files"])


def bind(value, catalog, workspace_id):
    if isinstance(value, dict):
        return {key: bind(item, catalog, workspace_id) for key, item in value.items()}
    if isinstance(value, list):
        return [bind(item, catalog, workspace_id) for item in value]
    if isinstance(value, str):
        result = re.sub(r"\bmaven_dev\b", catalog, value)
        for previous in OLD_WORKSPACES:
            result = result.replace(previous, workspace_id)
        return result
    return value


def prepare(workspace_id="7405611654917779", check=False):
    if not re.fullmatch(r"[0-9]+", workspace_id):
        raise ValueError("workspace_id must be numeric")
    count = verify_sources()
    dashboards = sorted((ROOT / "dashboard").glob("*.lvdash.json"))
    if len(dashboards) != 8:
        raise ValueError("Expected the eight supplied dashboard exports")
    for catalog in CATALOGS:
        folder = ROOT / ".generated/dashboards" / catalog
        if not check:
            folder.mkdir(parents=True, exist_ok=True)
        for source in dashboards:
            original = json.loads(source.read_text(encoding="utf-8-sig"))
            expected = bind(original, catalog, workspace_id)
            target = folder / source.name
            if check:
                if json.loads(target.read_text(encoding="utf-8")) != expected:
                    raise ValueError(f"Stale generated dashboard: {target.relative_to(ROOT)}")
            else:
                target.write_text(json.dumps(expected, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Verified {count} unchanged ZIP files; {'checked' if check else 'prepared'} 24 dashboard deployment copies.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace-id", default="7405611654917779")
    parser.add_argument("--check", action="store_true", help="Verify existing generated copies without writing files")
    args = parser.parse_args()
    prepare(args.workspace_id, args.check)
