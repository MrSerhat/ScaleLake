import hashlib
from io import BytesIO
from urllib.error import HTTPError

import pytest

from scalelake import delta_runtime, maven


def test_delta_fetch_verifies_and_reuses_jars(monkeypatch, tmp_path):
    data = b"synthetic verified jar"
    monkeypatch.setattr(delta_runtime, "JARS", {"component": hashlib.sha256(data).hexdigest()})
    downloads = []

    def download(url, timeout):
        downloads.append(url)
        return BytesIO(data)

    monkeypatch.setattr(maven, "urlopen", download)
    jars = delta_runtime.prepare_delta_jars(tmp_path)
    assert jars[0].read_bytes() == data
    assert delta_runtime.prepare_delta_jars(tmp_path) == jars
    assert downloads == [
        f"{maven.MAVEN}/io/delta/component/{delta_runtime.DELTA_VERSION}/{jars[0].name}"
    ]


def test_delta_fetch_rejects_unverified_jar(monkeypatch, tmp_path):
    monkeypatch.setattr(
        delta_runtime, "JARS", {"component": hashlib.sha256(b"expected").hexdigest()}
    )
    monkeypatch.setattr(maven, "urlopen", lambda *args, **kwargs: BytesIO(b"wrong bytes"))
    with pytest.raises(ValueError, match="SHA-256 check"):
        delta_runtime.prepare_delta_jars(tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_maven_download_limit_prevents_cache_update(monkeypatch, tmp_path):
    data = b"123456"
    monkeypatch.setattr(maven, "urlopen", lambda *args, **kwargs: BytesIO(data))
    with pytest.raises(ValueError, match="exceeded its download limit"):
        maven.prepare_jar(
            tmp_path,
            group="org.apache.iceberg",
            artifact="component",
            version="1",
            sha256=hashlib.sha256(data).hexdigest(),
            max_bytes=5,
        )
    assert list(tmp_path.iterdir()) == []


def test_maven_rate_limit_uses_verified_mirror(monkeypatch, tmp_path):
    data = b"verified jar"
    requests = []

    def download(url, timeout):
        requests.append(url)
        if url.startswith(maven.MAVEN):
            raise HTTPError(url, 429, "Too Many Requests", None, None)
        return BytesIO(data)

    monkeypatch.setattr(maven, "urlopen", download)
    jar = maven.prepare_jar(
        tmp_path,
        group="org.apache.iceberg",
        artifact="component",
        version="1",
        sha256=hashlib.sha256(data).hexdigest(),
    )
    assert jar.read_bytes() == data
    assert requests == [
        f"{mirror}/org/apache/iceberg/component/1/component-1.jar"
        for mirror in (maven.MAVEN, maven.MAVEN_MIRROR)
    ]
