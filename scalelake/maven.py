"""Cache pinned Maven jars after bounded download and SHA-256 verification."""

import hashlib
import tempfile
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

MAVEN = "https://repo.maven.apache.org/maven2"
MAVEN_MIRROR = "https://maven-central.storage-download.googleapis.com/maven2"
CHUNK_BYTES = 1024 * 1024


def verified(path, digest, max_bytes):
    if not path.is_file() or path.stat().st_size > max_bytes:
        return False
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest() == digest


def download(url, staged, max_bytes):
    digest = hashlib.sha256()
    size = 0
    with urlopen(url, timeout=30) as response, staged.open("wb") as output:
        while chunk := response.read(CHUNK_BYTES):
            size += len(chunk)
            if size > max_bytes:
                raise ValueError(f"Maven artifact exceeded its download limit: {staged.name}")
            digest.update(chunk)
            output.write(chunk)
    return digest.hexdigest()


def prepare_jar(cache, *, group, artifact, version, sha256, max_bytes=16 * 1024 * 1024):
    cache.mkdir(parents=True, exist_ok=True)
    jar = cache / f"{artifact}-{version}.jar"
    if verified(jar, sha256, max_bytes):
        return jar
    path = f"{group.replace('.', '/')}/{artifact}/{version}/{jar.name}"
    with tempfile.TemporaryDirectory(dir=cache) as staging:
        staged = Path(staging) / jar.name
        try:
            digest = download(f"{MAVEN}/{path}", staged, max_bytes)
        except HTTPError as error:
            if error.code not in {429, 500, 502, 503, 504}:
                raise
            error.close()
            digest = download(f"{MAVEN_MIRROR}/{path}", staged, max_bytes)
        if digest != sha256:
            raise ValueError(f"Maven artifact failed the SHA-256 check: {jar.name}")
        staged.replace(jar)
    return jar
