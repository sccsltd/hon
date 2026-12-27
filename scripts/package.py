"""Create the same verified component archive locally and on GitHub Releases."""
import argparse
import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

ROOT = Path(__file__).resolve().parents[1]
COMPONENT = ROOT / "custom_components" / "hon"


def package(tag=None):
    manifest = json.loads((COMPONENT / "manifest.json").read_text(encoding="utf-8"))
    version = manifest["version"]
    if tag is not None and tag.removeprefix("v") != version:
        raise ValueError(f"Release tag {tag} disagrees with manifest version {version}")
    if manifest["domain"] != COMPONENT.name or not all(
        manifest.get(key) for key in ("codeowners", "documentation", "issue_tracker", "name")
    ):
        raise ValueError("Invalid integration metadata")
    files = {
        path.relative_to(COMPONENT).as_posix(): path
        for path in COMPONENT.rglob("*")
        if path.is_file() and path.suffix in {".py", ".json", ".yaml", ".png"}
    }
    files["LICENSE"] = ROOT / "LICENSE"
    required = {"__init__.py", "manifest.json", "realtime.py", "primary.py", "recording.py", "translations/en.json",
                "services.yaml", "brand/icon.png"}
    if missing := required - files.keys():
        raise ValueError(f"Missing package files: {sorted(missing)}")
    archive = ROOT / "dist" / f"hon-{version}.zip"
    archive.parent.mkdir(exist_ok=True)
    with ZipFile(archive, "w", compression=ZIP_DEFLATED) as bundle:
        for name, path in sorted(files.items()):
            data = path.read_bytes()
            if name.endswith(".py"):
                compile(data, name, "exec")
            if name.endswith(".json"):
                json.loads(data)
            bundle.writestr(name, data)
    with ZipFile(archive) as bundle:
        if bundle.testzip() or set(bundle.namelist()) != files.keys():
            raise ValueError("Invalid ZIP contents")
    return archive


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", help="Check the release tag against the component version")
    print(package(parser.parse_args().tag))
