import hashlib
from io import BytesIO

import pytest

from scalelake import delta_runtime


def test_delta_fetch_verifies_and_reuses_jars(monkeypatch, tmp_path):
    data = b"synthetic verified jar"
    monkeypatch.setattr(delta_runtime, "JARS", {"component": hashlib.sha256(data).hexdigest()})
    downloads = []

    def download(url, timeout):
        downloads.append(url)
        return BytesIO(data)

    monkeypatch.setattr(delta_runtime, "urlopen", download)
    jars = delta_runtime.prepare_delta_jars(tmp_path)
    assert jars[0].read_bytes() == data
    assert delta_runtime.prepare_delta_jars(tmp_path) == jars
    assert downloads == [
        f"{delta_runtime.MAVEN}/component/{delta_runtime.DELTA_VERSION}/{jars[0].name}"
    ]


def test_delta_fetch_rejects_unverified_jar(monkeypatch, tmp_path):
    monkeypatch.setattr(
        delta_runtime, "JARS", {"component": hashlib.sha256(b"expected").hexdigest()}
    )
    monkeypatch.setattr(delta_runtime, "urlopen", lambda *args, **kwargs: BytesIO(b"wrong bytes"))
    with pytest.raises(ValueError, match="SHA-256 check"):
        delta_runtime.prepare_delta_jars(tmp_path)
    assert list(tmp_path.iterdir()) == []
