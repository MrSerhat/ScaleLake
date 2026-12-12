"""Fetch and verify the Maven artifacts needed by the pinned Spark image."""

import hashlib
import tempfile
from pathlib import Path
from urllib.request import urlopen

DELTA_VERSION = "3.3.3"
MAVEN = "https://repo.maven.apache.org/maven2/io/delta"
JARS = {
    "delta-spark_2.12": "4912bf902a1c453aba3bd838ff212dedd357155212f9bb37a6b47d97f2827ebc",
    "delta-storage": "45ad193053fd30cebe6d9ab1889873cde39b223a0f210e00ebee8b6642476901",
}
MAX_JAR_BYTES = 16 * 1024 * 1024


def verified(path, digest):
    if not path.is_file() or path.stat().st_size > MAX_JAR_BYTES:
        return False
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest() == digest


def prepare_delta_jars(cache):
    cache.mkdir(parents=True, exist_ok=True)
    jars = []
    for artifact, digest in JARS.items():
        jar = cache / f"{artifact}-{DELTA_VERSION}.jar"
        if not verified(jar, digest):
            url = f"{MAVEN}/{artifact}/{DELTA_VERSION}/{jar.name}"
            with (
                tempfile.TemporaryDirectory(dir=cache) as staging,
                urlopen(url, timeout=30) as response,
            ):
                staged = Path(staging) / jar.name
                data = response.read(MAX_JAR_BYTES + 1)
                if len(data) > MAX_JAR_BYTES or hashlib.sha256(data).hexdigest() != digest:
                    raise ValueError(f"Delta dependency failed the SHA-256 check: {jar.name}")
                staged.write_bytes(data)
                staged.replace(jar)
        jars.append(jar)
    return jars
