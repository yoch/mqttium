"""Prints the licences of the crates that the program contains, with their
texts as each crate gives them."""

import json
import subprocess
import sys
from pathlib import Path

NAMES = ("license", "licence", "copying", "copyright", "notice", "unlicense")


def crates():
    host = next(
        line.split()[1]
        for line in subprocess.check_output(["rustc", "-vV"], text=True).splitlines()
        if line.startswith("host: ")
    )
    command = ["cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform", host]
    metadata = json.loads(subprocess.check_output(command))
    packages = {package["id"]: package for package in metadata["packages"]}
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    todo = [i for i, package in packages.items() if package["name"] == "mqttiumd"]
    seen = set()
    while todo:
        crate = todo.pop()
        if crate not in seen:
            seen.add(crate)
            todo += [
                dep["pkg"]
                for dep in nodes[crate]["deps"]
                if any(kind["kind"] is None for kind in dep["dep_kinds"])
            ]
    # The crates of this workspace have no source: the package's own licence.
    return sorted(
        (packages[i] for i in seen if packages[i]["source"]),
        key=lambda package: (package["name"], package["version"]),
    )


for crate in crates():
    folder = Path(crate["manifest_path"]).parent
    texts = sorted(
        path
        for path in folder.rglob("*")
        if path.is_file() and path.name.lower().startswith(NAMES) and path.suffix != ".rs"
    )
    if not texts:
        print(f"{crate['name']} has no text of its licence", file=sys.stderr)
    print(f"{'=' * 72}\n{crate['name']} {crate['version']}: {crate['license']}")
    print(crate["repository"] or "", end="\n\n")
    for path in texts:
        print(f"--- {path.relative_to(folder)}\n{path.read_text(errors='replace')}")
