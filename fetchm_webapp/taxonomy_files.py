"""NCBI's taxonomy files for placing genomes, kept fresh in the data folder.

The names of hosts keep using the files that came with the installation, so a newer
download never changes a host label. If a download fails, the last good files serve.
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import shutil
import tarfile
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Iterable

URL = "https://ftp.ncbi.nlm.nih.gov/pub/taxonomy/taxdump.tar.gz"
FILES = ("names.dmp", "nodes.dmp", "merged.dmp", "delnodes.dmp")
MAX_AGE_DAYS = 7
# An older name of the same taxon counts; common names, authorities and names that were only part of a taxon do not.
_NAME_KINDS = ("scientific name", "equivalent name", "synonym", "homotypic synonym", "heterotypic synonym", "basionym")


def own_folder() -> Path:
    return Path(os.environ.get("FETCHM_WEBAPP_GENOME_TAXONOMY_DIR") or Path(__file__).resolve().parent / "data" / "ncbi_taxonomy")


def installed_folder() -> Path:
    return Path(os.environ.get("FETCHM_WEBAPP_TAXONKIT_DATA_DIR") or os.environ.get("TAXONKIT_DB") or Path.home() / ".taxonkit")


def folder() -> Path:
    own = own_folder()
    return own if all((own / name).is_file() for name in FILES) else installed_folder()


def refresh(max_age_days: float = MAX_AGE_DAYS) -> Path:
    """Get NCBI's present files when ours are older than a week. The old set serves until the new one is complete."""
    own = own_folder()
    marker = own / FILES[0]
    if marker.is_file() and time.time() - marker.stat().st_mtime < max_age_days * 86400:
        return folder()
    try:
        own.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=own.parent, prefix="ncbi_taxonomy_new_") as work:
            archive = Path(work) / "taxdump.tar.gz"
            with urllib.request.urlopen(URL, timeout=120) as answer, archive.open("wb") as handle:
                shutil.copyfileobj(answer, handle, 1 << 20)
            with urllib.request.urlopen(URL + ".md5", timeout=60) as answer:
                expected = answer.read().split()[0].decode("ascii")
            if hashlib.md5(archive.read_bytes()).hexdigest() != expected:
                raise ValueError("NCBI's taxonomy file arrived damaged.")
            ready = Path(work) / "ready"
            ready.mkdir()
            with tarfile.open(archive) as pack:
                for name in FILES:
                    with pack.extractfile(name) as source, (ready / name).open("wb") as target:
                        shutil.copyfileobj(source, target, 1 << 20)
            own.mkdir(exist_ok=True)
            for name in reversed(FILES):
                os.replace(ready / name, own / name)
    except Exception:
        logging.exception("NCBI's taxonomy files could not be refreshed; the present ones stay in use.")
    return folder()


def ids_by_name(names: Iterable[str], where: Path | None = None) -> dict[str, list[int]]:
    """NCBI numbers of exact organism names. The present scientific name wins over an older name; a name can belong to several taxa."""
    # Some earlier names carry their author: "Sinorhizobium meliloti (Dangeard 1926) De Lajudie et al. 1994".
    with_author = re.compile(r"([A-Z][a-z]+ [a-z-]+) (?:\([A-Z]|[A-Z][a-z]+ |corrig\.)")
    wanted = {" ".join(str(name).split()).casefold(): str(name) for name in names if str(name or "").strip()}
    found: dict[str, dict[int, set[int]]] = {}
    path = (where or folder()) / "names.dmp"
    if not wanted or not path.is_file():
        return {}
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            parts = line.split("\t|", 4)
            name, kind = parts[1].strip(), parts[3].strip()
            key = name.casefold()
            if kind in _NAME_KINDS and key in wanted:
                found.setdefault(key, {}).setdefault(int(kind != _NAME_KINDS[0]), set()).add(int(parts[0]))
            elif kind in (*_NAME_KINDS, "authority") and (match := with_author.match(name)) and (key := match[1].casefold()) in wanted:
                found.setdefault(key, {}).setdefault(2, set()).add(int(parts[0]))
    return {name: sorted(found[key][min(found[key])]) for key, name in wanted.items() if key in found}
