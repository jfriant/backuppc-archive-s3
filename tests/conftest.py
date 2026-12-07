import os
import random
import shutil
import subprocess
import sys
import tempfile
import textwrap

import boto3
import pytest
from moto import mock_aws

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from s3deep.config import MIB, Config  # noqa: E402
from s3deep.store import Store  # noqa: E402

BUCKET = "test-bucket"
HOST = "client.example"


def fake_tar_bytes(size: int, seed: int) -> bytes:
    """Deterministic, partly compressible data standing in for a tar stream."""
    rng = random.Random(seed)
    out = bytearray()
    while len(out) < size:
        out += rng.randbytes(64 * 1024) if rng.random() < 0.5 else bytes(64 * 1024)
    return bytes(out[:size])


@pytest.fixture(scope="session")
def gpg_home():
    # A short path keeps gpg-agent's socket path under the UNIX socket length limit.
    home = tempfile.mkdtemp(prefix="s3deep-gpg-")
    os.chmod(home, 0o700)
    subprocess.run(
        ["gpg", "--homedir", home, "--batch", "--passphrase", "",
         "--quick-generate-key", "s3deep test <test@example.invalid>", "default", "default", "never"],
        check=True, capture_output=True)
    out = subprocess.run(["gpg", "--homedir", home, "--batch", "--with-colons", "--list-keys"],
                         check=True, capture_output=True, text=True).stdout
    fpr = next(line.split(":")[9] for line in out.splitlines() if line.startswith("fpr:"))
    yield home, fpr
    subprocess.run(["gpgconf", "--homedir", home, "--kill", "all"], capture_output=True)
    shutil.rmtree(home, ignore_errors=True)


@pytest.fixture
def fake_tar(tmp_path):
    """A stand-in for BackupPC_tarCreate controlled by FAKE_TAR_* environment variables."""
    script = tmp_path / "BackupPC_tarCreate"
    script.write_text(textwrap.dedent(f"""\
        #!{sys.executable}
        import os, sys
        sys.path.insert(0, {os.path.dirname(os.path.abspath(__file__))!r})
        from conftest import fake_tar_bytes
        data = fake_tar_bytes(int(os.environ["FAKE_TAR_SIZE"]), int(os.environ.get("FAKE_TAR_SEED", "1")))
        sys.stdout.buffer.write(data)
        sys.stdout.flush()
        sys.exit(int(os.environ.get("FAKE_TAR_EXIT", "0")))
        """))
    script.chmod(0o755)
    return str(script)


@pytest.fixture
def aws(monkeypatch):
    for k, v in {"AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing",
                 "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket=BUCKET)
        yield


@pytest.fixture
def spool(tmp_path):
    d = tmp_path / "spool"
    d.mkdir()
    return d


@pytest.fixture
def cfg(gpg_home):
    home, fpr = gpg_home
    return Config(
        bucket=BUCKET,
        region="us-east-1",
        gpg_recipient=fpr,
        gpg_path=shutil.which("gpg"),
        gpg_homedir=home,
        compression="zstd",
        zstd_path=shutil.which("zstd"),
        chunk_size=1 * MIB,
        buffer_chunks=2,
        part_size=5 * MIB,
        upload_retries=1,
        nice=0,
    ).validate()


@pytest.fixture
def store(aws, cfg):
    return Store(cfg)


@pytest.fixture
def config_file(tmp_path, cfg, monkeypatch):
    """Write cfg as TOML and point BACKUPPC_S3DEEP_CONFIG at it."""
    def write(**overrides):
        c = {**cfg.__dict__, **overrides}
        text = textwrap.dedent(f"""\
            [s3]
            bucket = "{c['bucket']}"
            region = "{c['region']}"
            [gpg]
            recipient = "{c['gpg_recipient']}"
            path = "{c['gpg_path']}"
            homedir = "{c['gpg_homedir']}"
            [compression]
            method = "{c['compression']}"
            zstd_path = "{c['zstd_path']}"
            [spool]
            chunk_size_mib = {c['chunk_size'] // MIB}
            buffer_chunks = {c['buffer_chunks']}
            [upload]
            part_size_mib = {c['part_size'] // MIB}
            retries = {c['upload_retries']}
            [prune]
            keep_last = {c['keep_last']}
            min_age_days = {c['min_age_days']}
            [log]
            nice = 0
            """)
        path = tmp_path / "config.toml"
        path.write_text(text)
        monkeypatch.setenv("BACKUPPC_S3DEEP_CONFIG", str(path))
        return path
    write()
    return write
