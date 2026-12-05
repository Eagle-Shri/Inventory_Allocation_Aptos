"""Build the submission zip:  python tools/package.py "Full Name"   ->  FullName_P1.zip

One project folder inside the zip. Excludes the problem PDFs (they must stay private),
caches, harness output and old zips. Includes .git so the commit history travels with it.
"""
import fnmatch
import os
import sys
import zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXCLUDE_DIRS = {"__pycache__", ".pytest_cache", ".hypothesis", ".venv", "out"}
EXCLUDE_FILES = ["*.pdf", "*.zip", "*.pyc"]


def main(full_name: str) -> str:
    folder = "".join(full_name.split()) + "_P1"
    target = os.path.join(ROOT, folder + ".zip")
    n = 0
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as z:
        for dirpath, dirnames, filenames in os.walk(ROOT):
            dirnames[:] = [d for d in dirnames if d not in EXCLUDE_DIRS]
            for f in filenames:
                if any(fnmatch.fnmatch(f, p) for p in EXCLUDE_FILES):
                    continue
                path = os.path.join(dirpath, f)
                z.write(path, os.path.join(folder, os.path.relpath(path, ROOT)))
                n += 1
    print(f"wrote {target} ({n} files, {os.path.getsize(target) // 1024} KiB)")
    return target


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit('usage: python tools/package.py "Full Name"')
    main(sys.argv[1])
