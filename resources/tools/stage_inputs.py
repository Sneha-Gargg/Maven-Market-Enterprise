"""Stage a hash-verified captured landing snapshot in TEST or PROD only.

Creates missing files without overwrite. Does not seed MongoDB/Kafka, write raw
archives, delete data, or copy Spark ingestion metadata/checkpoints.
"""
import argparse
import concurrent.futures
import hashlib
import json
import subprocess
import tempfile
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True, choices=("test", "prod"))
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--captured", required=True, type=Path)
    parser.add_argument("--databricks-cli", default="databricks")
    parser.add_argument("--profile", default="maven-dev-deploy")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    assert manifest["source"] == "/Volumes/maven_dev/landing/synthetic_files"
    captured = args.captured.resolve()
    target = f"/Volumes/maven_{args.target}/landing/synthetic_files"
    files = manifest["files"]
    for item in files:
        relative = Path(item["relative_path"])
        local = (captured / relative).resolve()
        assert local.is_relative_to(captured) and len(relative.parts) == 2
        assert not relative.name.startswith((".", "_"))
        assert hashlib.sha256(local.read_bytes()).hexdigest() == item["sha256"], f"Captured input changed: {relative}"
    print(f"Validated {len(files)} captured inputs; target={target}; apply={args.apply}")
    if not args.apply:
        return

    def cli(*words):
        result = subprocess.run([args.databricks_cli, *words, "-p", args.profile], capture_output=True, text=True, encoding="utf-8")
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        return result.stdout

    for folder in sorted({Path(item["relative_path"]).parts[0] for item in files}):
        cli("fs", "mkdir", "dbfs:" + target + "/" + folder)
    with tempfile.TemporaryDirectory(prefix="maven-captured-inputs-") as temporary:
        cache = Path(temporary)

        def copy_one(item):
            relative = item["relative_path"]
            remote = target + "/" + relative
            # Read to check existing content; only a definite not-found permits creation.
            local_copy = cache / relative
            local_copy.parent.mkdir(parents=True, exist_ok=True)
            result = subprocess.run([args.databricks_cli, "fs", "cp", "dbfs:" + remote, str(local_copy), "-p", args.profile], capture_output=True, text=True, encoding="utf-8")
            if result.returncode == 0:
                assert hashlib.sha256(local_copy.read_bytes()).hexdigest() == item["sha256"], f"Existing target file differs: {relative}"
                return "verified"
            message = (result.stderr + result.stdout).lower()
            assert any(text in message for text in ("not found", "does not exist", "not exist")), f"Cannot inspect target: {result.stderr}"
            cli("fs", "cp", str(captured / relative), "dbfs:" + remote)
            return "created"

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(copy_one, files))
    print(f"PASS: {results.count('created')} created, {results.count('verified')} verified; raw archives and checkpoints unchanged")


if __name__ == "__main__":
    main()
