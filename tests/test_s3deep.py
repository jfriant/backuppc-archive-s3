import io
import threading
import time

import pytest

from conftest import BUCKET, HOST, fake_tar_bytes
from s3deep import archive_host, manage
from s3deep.config import MIB, ConfigError, config_from_dict
from s3deep.store import Store


def run_archive(fake_tar, spool, monkeypatch, num=1, size=int(3.5 * MIB), seed=1, exit_code=0):
    monkeypatch.setenv("FAKE_TAR_SIZE", str(size))
    monkeypatch.setenv("FAKE_TAR_SEED", str(seed))
    monkeypatch.setenv("FAKE_TAR_EXIT", str(exit_code))
    argv = ["BackupPC_archiveHost_s3deep", fake_tar, "/usr/bin/split", "", HOST, str(num),
            "/usr/bin/gzip", ".gz", "0", str(spool), "", "*"]
    return archive_host.main(argv)


def restore_and_download(store, num=1) -> bytes:
    out = io.StringIO()
    assert manage.main(["restore-request", HOST, str(num)], store=store, out=out) == 0
    assert manage.main(["restore-status", HOST, str(num)], store=store, out=out) == 0
    manifest = store.get_manifest(HOST, num)
    buf = io.BytesIO()
    manage.download(store, manifest, buf, store.cfg)
    return buf.getvalue()


real_upload_chunk = Store.upload_chunk


def count_uploads(monkeypatch, fail_on=None, delay=0.0):
    """Wrap Store.upload_chunk to count calls, optionally failing or slowing them."""
    calls = []
    real = real_upload_chunk

    def wrapped(self, path, info):
        calls.append(info.index)
        if delay:
            time.sleep(delay)
        if fail_on is not None and len(calls) == fail_on:
            raise OSError("simulated network failure")
        return real(self, path, info)

    monkeypatch.setattr(Store, "upload_chunk", wrapped)
    return calls


def test_round_trip(store, fake_tar, spool, config_file, monkeypatch):
    assert run_archive(fake_tar, spool, monkeypatch) == 0

    manifest = store.get_manifest(HOST, 1)
    assert [c["index"] for c in manifest["chunks"]] == [1, 2, 3, 4]
    assert manifest["raw_size"] == int(3.5 * MIB)
    for c in manifest["chunks"]:
        head = store.s3.head_object(Bucket=BUCKET, Key=c["key"])
        assert head["StorageClass"] == "DEEP_ARCHIVE"
        assert c["key"].startswith(f"backuppc/{HOST}/1/chunk-")
    assert not any(spool.iterdir()) or [p.name for p in spool.iterdir()] == [f".{HOST}.s3deep.lock"]

    out = io.StringIO()
    assert manage.main(["verify", HOST, "1"], store=store, out=out) == 0
    assert "OK" in out.getvalue()
    assert restore_and_download(store) == fake_tar_bytes(int(3.5 * MIB), 1)


def test_download_before_restore_fails_clearly(store, fake_tar, spool, config_file, monkeypatch):
    assert run_archive(fake_tar, spool, monkeypatch) == 0
    with pytest.raises(manage.ManageError, match="not restored yet"):
        manage.download(store, store.get_manifest(HOST, 1), io.BytesIO(), store.cfg)


def test_resume_after_upload_failure(store, fake_tar, spool, config_file, monkeypatch):
    calls = count_uploads(monkeypatch, fail_on=3)
    assert run_archive(fake_tar, spool, monkeypatch) == 1
    assert store.get_manifest(HOST, 1) is None
    assert [c.index for c in store.existing_chunks(HOST, 1)] == [1, 2]

    monkeypatch.setattr(Store, "upload_chunk", real_upload_chunk)
    calls = count_uploads(monkeypatch)  # no more failures
    assert run_archive(fake_tar, spool, monkeypatch) == 0
    assert calls == [3, 4]  # chunks 1 and 2 were verified, not re-uploaded
    assert restore_and_download(store) == fake_tar_bytes(int(3.5 * MIB), 1)


def test_resume_with_changed_stream_starts_over(store, fake_tar, spool, config_file, monkeypatch):
    count_uploads(monkeypatch, fail_on=3)
    assert run_archive(fake_tar, spool, monkeypatch, seed=1) == 1

    calls = count_uploads(monkeypatch)
    assert run_archive(fake_tar, spool, monkeypatch, seed=2) == 0
    assert calls == [1, 2, 3, 4]
    assert restore_and_download(store) == fake_tar_bytes(int(3.5 * MIB), 2)


def test_spool_never_exceeds_buffer(store, fake_tar, spool, config_file, monkeypatch, cfg):
    peak = [0]
    work_dir = spool / f"{HOST}.1.s3deep"
    done = threading.Event()

    def sample():
        while not done.is_set():
            try:
                peak[0] = max(peak[0], len(list(work_dir.iterdir())))
            except FileNotFoundError:
                pass
            time.sleep(0.005)

    sampler = threading.Thread(target=sample)
    sampler.start()
    count_uploads(monkeypatch, delay=0.3)  # uploads slower than encoding
    try:
        assert run_archive(fake_tar, spool, monkeypatch, size=int(6.5 * MIB)) == 0
    finally:
        done.set()
        sampler.join()
    assert peak[0] == cfg.buffer_chunks  # the buffer fills up, but never beyond its limit


def test_tar_failure_uploads_no_final_chunk(store, fake_tar, spool, config_file, monkeypatch):
    calls = count_uploads(monkeypatch)
    assert run_archive(fake_tar, spool, monkeypatch, size=int(1.5 * MIB), exit_code=3) == 1
    assert store.get_manifest(HOST, 1) is None
    assert calls == [1]  # the short final chunk from a failed tar is never uploaded


def test_already_archived_is_skipped(store, fake_tar, spool, config_file, monkeypatch):
    assert run_archive(fake_tar, spool, monkeypatch) == 0
    calls = count_uploads(monkeypatch)
    assert run_archive(fake_tar, spool, monkeypatch) == 0
    assert calls == []


def test_missing_spool_dir_explains_docker_paths(store, fake_tar, tmp_path, config_file, monkeypatch, capsys):
    assert run_archive(fake_tar, tmp_path / "srv" / "backuppc" / "archive", monkeypatch) == 1
    assert "Docker" in capsys.readouterr().out


def test_missing_public_key(store, fake_tar, spool, config_file, monkeypatch, capsys):
    config_file(gpg_recipient="F" * 40)
    assert run_archive(fake_tar, spool, monkeypatch) == 1
    assert "not found in keyring" in capsys.readouterr().out


def test_prune_after_archive(store, fake_tar, spool, config_file, monkeypatch):
    config_file(keep_last=2, min_age_days=0)
    for num in (1, 2, 3, 4):
        assert run_archive(fake_tar, spool, monkeypatch, num=num, size=MIB // 2) == 0
    assert [b.num for b in store.list_backups(HOST)] == [3, 4]


def test_prune_respects_minimum_age(store, fake_tar, spool, config_file, monkeypatch):
    config_file(keep_last=1, min_age_days=180)
    for num in (1, 2):
        assert run_archive(fake_tar, spool, monkeypatch, num=num, size=MIB // 2) == 0
    assert [b.num for b in store.list_backups(HOST)] == [1, 2]


def test_prune_skips_incomplete_backups(store, fake_tar, spool, config_file, monkeypatch):
    count_uploads(monkeypatch, fail_on=2)
    assert run_archive(fake_tar, spool, monkeypatch, num=1) == 1
    monkeypatch.setattr(Store, "upload_chunk", real_upload_chunk)
    config_file(keep_last=1, min_age_days=0)
    for num in (2, 3):
        assert run_archive(fake_tar, spool, monkeypatch, num=num, size=MIB // 2) == 0
    backups = {b.num: b.complete for b in store.list_backups(HOST)}
    assert backups == {1: False, 3: True}


def test_stale_objects_are_removed_on_resume(store):
    prefix = store.backup_prefix(HOST, 7)
    store.s3.put_object(Bucket=BUCKET, Key=prefix + "chunk-00001.tar.zst.gpg", Body=b"no metadata")
    store.s3.put_object(Bucket=BUCKET, Key=prefix + "junk.txt", Body=b"x")
    assert store.existing_chunks(HOST, 7) == []
    assert store.list_objects(prefix) == []


def test_list_and_delete(store, fake_tar, spool, config_file, monkeypatch):
    assert run_archive(fake_tar, spool, monkeypatch, size=MIB // 2) == 0
    out = io.StringIO()
    manage.main(["list"], store=store, out=out)
    assert HOST in out.getvalue() and "complete" in out.getvalue()
    assert manage.main(["delete", HOST, "1"], store=store, out=out) == 1  # needs --yes
    assert manage.main(["delete", HOST, "1", "--yes"], store=store, out=out) == 0
    assert store.list_backups(HOST) == []


def test_init_bucket_keeps_other_lifecycle_rules(store):
    store.s3.put_bucket_lifecycle_configuration(Bucket=BUCKET, LifecycleConfiguration={"Rules": [
        {"ID": "other", "Filter": {"Prefix": "x/"}, "Status": "Enabled", "Expiration": {"Days": 30}}]})
    assert manage.main(["init-bucket"], store=store, out=io.StringIO()) == 0
    assert manage.main(["init-bucket"], store=store, out=io.StringIO()) == 0
    rules = store.s3.get_bucket_lifecycle_configuration(Bucket=BUCKET)["Rules"]
    assert sorted(r["ID"] for r in rules) == ["other", manage.LIFECYCLE_RULE_ID]


def test_config_parsing():
    cfg = config_from_dict({
        "s3": {"bucket": "b"}, "gpg": {"recipient": "ABC"},
        "spool": {"chunk_size_mib": 4096}, "upload": {"part_size_mib": 16}})
    assert cfg.chunk_size == 4096 * MIB and cfg.part_size == 16 * MIB
    with pytest.raises(ConfigError, match="unknown setting"):
        config_from_dict({"s3": {"bucket": "b", "bukcet": "x"}, "gpg": {"recipient": "A"}})
    with pytest.raises(ConfigError, match="part limit"):
        config_from_dict({"s3": {"bucket": "b"}, "gpg": {"recipient": "A"},
                          "spool": {"chunk_size_mib": 1_000_000}, "upload": {"part_size_mib": 5}})
