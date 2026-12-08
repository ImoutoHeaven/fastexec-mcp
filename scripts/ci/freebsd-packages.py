"""Stage the FreeBSD Rust and LLVM packages for the VM's native pkg install."""

import hashlib
import json
import logging
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def select_packages():
    candidates = {
        pkg["name"]: pkg
        for pkg in map(json.loads, sys.stdin.buffer)
        if pkg["name"] == "rust" or re.fullmatch(r"llvm\d*", pkg["name"])
    }
    (llvm_name,) = candidates["llvm"]["deps"].keys() & candidates.keys()
    return [
        {key: pkg[key] for key in ("path", "sum", "pkgsize")}
        for pkg in (candidates["rust"], candidates[llvm_name])
    ]


def matches_index(path, pkg):
    if not path.is_file() or path.stat().st_size != pkg["pkgsize"]:
        return False
    with path.open("rb") as archive:
        digest = hashlib.file_digest(archive, "blake2b").digest()
    # pkg checksum type 2 reads BLAKE2b-512 five bits at a time, least significant first.
    bits = int.from_bytes(digest, "little")
    alphabet = "ybndrfg8ejkmcpqxot1uwisza345h769"
    encoded = "".join(alphabet[(bits >> offset) & 31] for offset in range(0, 512, 5))
    return pkg["sum"] == "2$" + encoded


def prefetch(pkg):
    path = Path(".freebsd-packages") / Path(pkg["path"]).name
    if not pkg["sum"].startswith("2$"):
        sys.exit(f"Unsupported FreeBSD package checksum for {path.name}: {pkg['sum']}")
    if matches_index(path, pkg):
        logging.info("Verified cached %s (%d bytes)", path.name, pkg["pkgsize"])
        return

    url = f"{os.environ['FREEBSD_PACKAGES']}/{pkg['path']}"
    for mirror in ("pkg.freebsd.org", "pkg0.pao.freebsd.org"):
        logging.info("Downloading %s (%d bytes) from %s", path.name, pkg["pkgsize"], mirror)
        # --connect-to keeps the official URL, TLS hostname and HTTP Host on both routes.
        result = subprocess.run([
            "curl", "--fail", "--silent", "--show-error", "--location",
            "--connect-timeout", "15", "--speed-limit", "1048576", "--speed-time", "20",
            "--max-time", "360", "--connect-to", f"pkg.freebsd.org:443:{mirror}:443",
            "--output", str(path), url,
        ])
        if result.returncode == 0 and matches_index(path, pkg):
            logging.info("Verified downloaded %s (%d bytes)", path.name, pkg["pkgsize"])
            return
        logging.warning("Download or package verification failed for %s on %s", path.name, mirror)
    sys.exit(f"Could not fetch a verified FreeBSD package: {path.name}")


if __name__ == "__main__":
    if sys.argv[1:] == ["index"]:
        print(json.dumps(select_packages()))
    elif sys.argv[1:] == ["fetch"]:
        Path(".freebsd-packages").mkdir(exist_ok=True)
        logging.basicConfig(level=logging.INFO, format="%(message)s")
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(prefetch, json.load(sys.stdin)))
    else:
        sys.exit("Usage: freebsd-packages.py index|fetch")
