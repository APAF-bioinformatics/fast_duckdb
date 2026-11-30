#!/usr/bin/env python3
"""
Zenodo Automated API Deposition Tool for fast_duckdb.
Packages the repository into dist/fast_duckdb-<version>.zip, initializes a Zenodo
deposition, uploads the archive via the bucket API, applies metadata from .zenodo.json,
and supports draft preview or immediate DOI minting.

Usage:
  # 1. Package the repository into a clean distribution zip
  python3 scripts/zenodo_deposit.py --package

  # 2. Upload to Zenodo Sandbox (test mode)
  export ZENODO_TOKEN="your_sandbox_token"
  python3 scripts/zenodo_deposit.py --sandbox

  # 3. Upload to Production Zenodo (Draft mode - does not publish until approved)
  export ZENODO_TOKEN="your_production_token"
  python3 scripts/zenodo_deposit.py

  # 4. Upload and Publish permanently (mints DOI immediately)
  python3 scripts/zenodo_deposit.py --publish
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DIST_DIR = ROOT_DIR / "dist"
ZENODO_JSON_PATH = ROOT_DIR / ".zenodo.json"

ZENODO_PROD_URL = "https://zenodo.org/api"
ZENODO_SANDBOX_URL = "https://sandbox.zenodo.org/api"

INCLUDE_FILES = [
    "README.md",
    "LICENSE",
    "THIRD_PARTY_NOTICES",
    "CITATION.cff",
    ".zenodo.json",
    "Cargo.toml",
    "Cargo.lock",
    "references.md",
    ".gitignore",
]

INCLUDE_DIRS = [
    "fastduckdb",
    "formal",
    "benchmarks",
    "docs",
    "notes",
    "scripts",
]

EXCLUDE_DIRS = {
    ".git",
    ".lake",
    "target",
    "dist",
    "__pycache__",
    ".Rproj.user",
    ".vscode",
    "private",
    ".cargo",
    "vendor",
}

EXCLUDE_EXTENSIONS = {
    ".olean",
    ".ilean",
    ".o",
    ".so",
    ".dylib",
    ".dll",
    ".llbc",
    ".parquet",
    ".pyc",
}

EXCLUDE_FILENAMES = {
    ".DS_Store",
    "Thumbs.db",
}

EXCLUDE_REL_PATHS = {
    Path("fastduckdb/src/Makevars"),
    Path("fastduckdb/src/Makevars.win"),
}


def load_metadata(version: str) -> dict:
    """Load Zenodo metadata from .zenodo.json and attach the target version."""
    if not ZENODO_JSON_PATH.exists():
        print(f"Error: Metadata file not found at {ZENODO_JSON_PATH}", file=sys.stderr)
        sys.exit(1)

    with open(ZENODO_JSON_PATH, "r", encoding="utf-8") as f:
        metadata = json.load(f)

    metadata["version"] = version
    return {"metadata": metadata}


def should_skip_file(fpath: Path, rel_path: Path) -> bool:
    """Return True if a file should be excluded from the distribution zip."""
    if fpath.is_symlink():
        return True
    if fpath.name in EXCLUDE_FILENAMES:
        return True
    if fpath.suffix in EXCLUDE_EXTENSIONS:
        return True
    if rel_path in EXCLUDE_REL_PATHS:
        return True
    if "private" in rel_path.parts:
        return True
    # Keep essential dotfiles (.Rbuildignore, .gitignore, .zenodo.json), skip transient hidden files
    if fpath.name.startswith(".") and fpath.name not in {".Rbuildignore", ".gitignore", ".zenodo.json"}:
        return True
    return False


def package_repository(version: str) -> Path:
    """Create a clean distribution archive of the fast_duckdb repository."""
    DIST_DIR.mkdir(parents=True, exist_ok=True)
    prefix = f"fast_duckdb-{version}"
    archive_path = DIST_DIR / f"{prefix}.zip"
    print(f"Packaging repository into {archive_path}...")

    file_count = 0
    with zipfile.ZipFile(archive_path, "w", zipfile.ZIP_DEFLATED) as zipf:
        for fname in INCLUDE_FILES:
            fpath = ROOT_DIR / fname
            if fpath.exists() and not fpath.is_symlink():
                zipf.write(fpath, arcname=f"{prefix}/{fname}")
                file_count += 1

        for dname in INCLUDE_DIRS:
            dirpath = ROOT_DIR / dname
            if not dirpath.exists() or dirpath.is_symlink():
                continue
            for root, dirs, files in os.walk(dirpath, followlinks=False):
                dirs[:] = sorted(
                    d for d in dirs
                    if d not in EXCLUDE_DIRS
                    and not d.startswith("private")
                    and not (Path(root) / d).is_symlink()
                )
                for file in sorted(files):
                    fpath = Path(root) / file
                    rel_path = fpath.relative_to(ROOT_DIR)
                    if should_skip_file(fpath, rel_path):
                        continue
                    zipf.write(fpath, arcname=f"{prefix}/{rel_path}")
                    file_count += 1

    size_mb = archive_path.stat().st_size / (1024 * 1024)
    print(f"Archive created: {archive_path} ({file_count} files, {size_mb:.2f} MB)")
    return archive_path


def make_request(
    url: str,
    token: str,
    method: str = "GET",
    data: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> dict:
    """Execute an HTTP request against the Zenodo REST API."""
    req_headers = dict(headers) if headers else {}
    req_headers["Authorization"] = f"Bearer {token}"

    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req) as response:
            res_data = response.read()
            if res_data:
                return json.loads(res_data.decode("utf-8"))
            return {}
    except urllib.error.HTTPError as e:
        err_msg = e.read().decode("utf-8", errors="replace")
        print(f"Zenodo API Error ({e.code}): {err_msg}", file=sys.stderr)
        sys.exit(1)
    except urllib.error.URLError as e:
        print(f"Network Error: {e.reason}", file=sys.stderr)
        sys.exit(1)


def deposit_to_zenodo(token: str, version: str, sandbox: bool = False, publish: bool = False) -> None:
    """Execute the 4-step Zenodo deposition workflow."""
    base_url = ZENODO_SANDBOX_URL if sandbox else ZENODO_PROD_URL
    target_env = "Sandbox" if sandbox else "Production"
    print(f"\nInitiating Zenodo Deposition on [{target_env}] ({base_url})...")

    metadata_payload = load_metadata(version)
    archive_path = package_repository(version)

    print("1/4 Creating new deposition container...")
    depo_url = f"{base_url}/deposit/depositions"
    depo_data = make_request(
        depo_url,
        token,
        method="POST",
        data=b"{}",
        headers={"Content-Type": "application/json"},
    )

    depo_id = depo_data["id"]
    bucket_url = depo_data["links"]["bucket"]
    html_url = depo_data["links"]["html"]
    reserved_doi = depo_data.get("metadata", {}).get("prereserve_doi", {}).get("doi", "N/A")

    print(f"  Deposition ID: {depo_id}")
    print(f"  Draft URL:     {html_url}")
    print(f"  Reserved DOI:  {reserved_doi}")

    print(f"2/4 Uploading {archive_path.name} to storage bucket...")
    upload_url = f"{bucket_url}/{archive_path.name}"
    with open(archive_path, "rb") as f:
        file_bytes = f.read()

    make_request(
        upload_url,
        token,
        method="PUT",
        data=file_bytes,
        headers={"Content-Type": "application/octet-stream"},
    )
    print("  File upload complete.")

    print("3/4 Applying metadata from .zenodo.json...")
    update_url = f"{base_url}/deposit/depositions/{depo_id}"
    json_bytes = json.dumps(metadata_payload).encode("utf-8")
    make_request(
        update_url,
        token,
        method="PUT",
        data=json_bytes,
        headers={"Content-Type": "application/json"},
    )
    print("  Metadata attached.")

    if publish:
        print("4/4 Publishing deposition (minting permanent DOI)...")
        publish_url = f"{base_url}/deposit/depositions/{depo_id}/actions/publish"
        published_res = make_request(publish_url, token, method="POST")
        final_doi = published_res.get("doi", reserved_doi)
        print("\nDeposition published successfully!")
        print(f"  Permanent DOI: https://doi.org/{final_doi}")
        print(f"  Public Record: {published_res['links']['record_html']}")
    else:
        print("\nDraft deposition ready for review (not published):")
        print(f"  Review & Publish in Browser: {html_url}")
        print(f"  Reserved DOI:                {reserved_doi}")
        print("  To publish via API directly, re-run with --publish.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Zenodo Deposition Tool for fast_duckdb")
    parser.add_argument("--package", action="store_true", help="Package repository without uploading")
    parser.add_argument("--sandbox", action="store_true", help="Use Zenodo Sandbox environment (testing)")
    parser.add_argument("--publish", action="store_true", help="Publish immediately and mint permanent DOI")
    parser.add_argument("--version", type=str, default="v0.2.1", help="Release version tag (default: v0.2.1)")
    parser.add_argument("--token", type=str, default=None, help="Zenodo Personal Access Token")
    args = parser.parse_args()

    if args.package:
        package_repository(args.version)
        return

    token = (
        args.token
        or os.environ.get("ZENODO_TOKEN")
        or os.environ.get("ZENODO_ACCESS_TOKEN")
        or (os.environ.get("ZENODO_SANDBOX_TOKEN") if args.sandbox else None)
    )
    if not token:
        print("\nError: Zenodo access token not found.", file=sys.stderr)
        print("Provide --token <TOKEN> or export ZENODO_TOKEN (see references.md for Zenodo URLs).", file=sys.stderr)
        sys.exit(1)

    deposit_to_zenodo(token=token, version=args.version, sandbox=args.sandbox, publish=args.publish)


if __name__ == "__main__":
    main()
