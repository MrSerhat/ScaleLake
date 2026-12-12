"""Cache pinned Maven jars after bounded download and SHA-256 verification."""

import hashlib
import tempfile
from pathlib import Path
from urllib.request import urlopen

MAVEN = "https://repo.maven.apache.org/maven2"
CHUNK_BYTES = 1024 * 1024


def verified(path, digest, max_bytes):
    if not path.is_file() or path.stat().st_size > max_bytes:
        return False
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest() == digest


def prepare_jar(cache, *, group, artifact, version, sha256, max_bytes=16 * 1024 * 1024):
    cache.mkdir(parents=True, exist_ok=True)
    jar = cache / f"{artifact}-{version}.jar"
    if verified(jar, sha256, max_bytes):
        return jar
    url = f"{MAVEN}/{group.replace('.', '/')}/{artifact}/{version}/{jar.name}"
    digest = hashlib.sha256()
    size = 0
    with tempfile.TemporaryDirectory(dir=cache) as staging:
        staged = Path(staging) / jar.name
        with urlopen(url, timeout=30) as response, staged.open("wb") as output:
            while chunk := response.read(CHUNK_BYTES):
                size += len(chunk)
                if size > max_bytes:
                    raise ValueError(f"Maven artifact exceeded its download limit: {jar.name}")
                digest.update(chunk)
                output.write(chunk)
        if digest.hexdigest() != sha256:
            raise ValueError(f"Maven artifact failed the SHA-256 check: {jar.name}")
        staged.replace(jar)
    return jar
