"""Stream a BackupPC tar into encrypted chunks in S3, using a bounded on-disk spool.

    BackupPC_tarCreate --> slice into chunk_size pieces of raw tar
                       --> per chunk: zstd | gpg --encrypt --> spool file
                       --> uploader thread: multipart upload to S3, delete spool file

Each chunk is compressed and encrypted independently, so a chunk already in S3 never
has to be re-created. To resume, the tar stream is regenerated, the bytes covered by
the uploaded chunks are read and checked against the SHA-256 recorded in each chunk's
metadata (but not uploaded again), and work continues with the next chunk.
"""

import hashlib
import logging
import queue
import shutil
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from . import codec
from .store import MANIFEST_FORMAT, ChunkInfo, Store

logger = logging.getLogger("s3deep")

READ_BLOCK = 4 * 1024 * 1024
VERSION = "2.0"


class ArchiveError(Exception):
    pass


class StreamMismatch(ArchiveError):
    """The regenerated tar stream does not match the chunks already uploaded."""


def fmt_bytes(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024 or unit == "TiB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024


def _rate(n: int, seconds: float) -> str:
    return f"{fmt_bytes(n / max(seconds, 0.001))}/s"


def sha256_file(path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fd:
        while block := fd.read(READ_BLOCK):
            h.update(block)
    return h.hexdigest()


class Uploader(threading.Thread):
    """Uploads spool files in order, freeing a buffer slot after each one."""

    def __init__(self, store: Store, slots: threading.Semaphore):
        super().__init__(name="uploader", daemon=True)
        self.store = store
        self.slots = slots
        self.queue: queue.Queue = queue.Queue()
        self.error: BaseException | None = None
        self.uploaded: list[ChunkInfo] = []

    def run(self):
        while (item := self.queue.get()) is not None:
            path, info = item
            if self.error is None:
                try:
                    start = time.monotonic()
                    self.store.upload_chunk(path, info)
                    logger.info("uploaded chunk %i (%s) in %is, %s", info.index,
                                fmt_bytes(info.enc_length), time.monotonic() - start,
                                _rate(info.enc_length, time.monotonic() - start))
                    self.uploaded.append(info)
                except BaseException as e:  # noqa: BLE001 - reported to the main thread
                    logger.error("upload of chunk %i failed: %s", info.index, e)
                    self.error = e
            Path(path).unlink(missing_ok=True)
            self.slots.release()


class Archiver:
    def __init__(self, cfg, store: Store, host: str, num: int, tar_cmd: list[str], spool_dir):
        self.cfg = cfg
        self.store = store
        self.host = host
        self.num = num
        self.tar_cmd = tar_cmd
        self.work_dir = Path(spool_dir) / f"{host}.{num}.s3deep"

    def run(self) -> dict:
        existing_manifest = self.store.get_manifest(self.host, self.num)
        if existing_manifest is not None:
            logger.info("%s #%i is already archived (%i chunks); nothing to do",
                        self.host, self.num, len(existing_manifest["chunks"]))
            return existing_manifest

        self.store.abort_incomplete_uploads(self.store.backup_prefix(self.host, self.num))
        existing = self.store.existing_chunks(self.host, self.num)
        if existing:
            logger.info("resuming: %i chunk(s), %s of raw tar, already in S3",
                        len(existing), fmt_bytes(sum(c.raw_length for c in existing)))
        try:
            return self._run_once(existing)
        except StreamMismatch as e:
            if not existing:
                raise
            logger.warning("%s; discarding the %i uploaded chunk(s) and starting over",
                           e, len(existing))
            self.store.delete_backup(self.host, self.num)
            return self._run_once([])

    # ------------------------------------------------------------------

    def _prepare_work_dir(self):
        if self.work_dir.exists():
            logger.info("removing leftover spool files in %s", self.work_dir)
            shutil.rmtree(self.work_dir)
        self.work_dir.mkdir(parents=True)

    def _run_once(self, existing: list[ChunkInfo]) -> dict:
        started = datetime.now(timezone.utc)
        t0 = time.monotonic()
        self._prepare_work_dir()
        logger.info("running: %s", " ".join(self.tar_cmd))
        tar = subprocess.Popen(self.tar_cmd, stdout=subprocess.PIPE)
        slots = threading.Semaphore(self.cfg.buffer_chunks)
        uploader = Uploader(self.store, slots)
        total_hash = hashlib.sha256()
        encoder = None
        try:
            offset = self._verify_existing(tar.stdout, existing, total_hash)
            uploader.start()
            index = len(existing) + 1
            while True:
                self._acquire(slots, uploader)
                first = tar.stdout.read(min(READ_BLOCK, self.cfg.chunk_size))
                if not first:
                    slots.release()
                    break
                path = self.work_dir / Path(self._key(index)).name
                chunk_t0 = time.monotonic()
                chunk_hash = hashlib.sha256()
                encoder = codec.encoder(self.cfg, path)
                length = 0
                block = first
                while block:
                    chunk_hash.update(block)
                    total_hash.update(block)
                    encoder.write(block)
                    length += len(block)
                    remaining = self.cfg.chunk_size - length
                    if remaining == 0:
                        break
                    block = tar.stdout.read(min(READ_BLOCK, remaining))
                encoder.wait()
                encoder = None
                last = length < self.cfg.chunk_size
                if last:
                    # Never upload the final chunk of a tar stream that failed.
                    self._check_tar(tar)
                info = ChunkInfo(
                    index=index,
                    key=self._key(index),
                    compression=self.cfg.compression,
                    raw_offset=offset,
                    raw_length=length,
                    raw_sha256=chunk_hash.hexdigest(),
                    enc_length=path.stat().st_size,
                    enc_sha256=sha256_file(path),
                )
                elapsed = time.monotonic() - chunk_t0
                logger.info("encoded chunk %i: %s raw -> %s encrypted (%.0f%%) in %is, %s",
                            index, fmt_bytes(length), fmt_bytes(info.enc_length),
                            100 * info.enc_length / length, elapsed, _rate(length, elapsed))
                uploader.queue.put((path, info))
                offset += length
                index += 1
                if last:
                    break
            self._check_tar(tar)
            uploader.queue.put(None)
            uploader.join()
            if uploader.error is not None:
                raise ArchiveError(f"upload failed: {uploader.error}") from uploader.error
        finally:
            if encoder is not None:
                encoder.kill()
            if tar.poll() is None:
                tar.kill()
                tar.wait()
            if uploader.is_alive():
                uploader.error = uploader.error or ArchiveError("aborted")
                uploader.queue.put(None)
                uploader.join(timeout=60)
            tar.stdout.close()

        chunks = sorted(existing + uploader.uploaded, key=lambda c: c.index)
        if not chunks:
            raise ArchiveError("BackupPC_tarCreate produced no data")
        manifest = {
            "format": MANIFEST_FORMAT,
            "tool_version": VERSION,
            "host": self.host,
            "backup_num": self.num,
            "tar_command": self.tar_cmd,
            "started": started.isoformat(),
            "completed": datetime.now(timezone.utc).isoformat(),
            "gpg_recipient": self.cfg.gpg_recipient,
            "chunk_size": self.cfg.chunk_size,
            "raw_size": offset,
            "raw_sha256": total_hash.hexdigest(),
            "encrypted_size": sum(c.enc_length for c in chunks),
            "chunks": [c.to_dict() for c in chunks],
        }
        self.store.put_manifest(self.host, self.num, manifest)
        shutil.rmtree(self.work_dir, ignore_errors=True)
        elapsed = time.monotonic() - t0
        logger.info("archived %s #%i: %s raw, %s in S3, %i chunks, %is (%s)",
                    self.host, self.num, fmt_bytes(offset), fmt_bytes(manifest["encrypted_size"]),
                    len(chunks), elapsed, _rate(offset, elapsed))
        return manifest

    def _key(self, index: int) -> str:
        return self.store.chunk_key(self.host, self.num, index, self.cfg.compression)

    @staticmethod
    def _acquire(slots: threading.Semaphore, uploader: Uploader):
        """Wait for a free spool slot, bailing out if the uploader has failed."""
        while not slots.acquire(timeout=1):
            if uploader.error is not None:
                break
        if uploader.error is not None:
            raise ArchiveError(f"upload failed: {uploader.error}") from uploader.error

    def _check_tar(self, tar: subprocess.Popen):
        rc = tar.wait()
        if rc != 0:
            raise ArchiveError(f"BackupPC_tarCreate exited with status {rc}")

    def _verify_existing(self, stream, existing: list[ChunkInfo], total_hash) -> int:
        """Read past the tar bytes already uploaded, checking they are unchanged."""
        offset = 0
        for info in existing:
            t0 = time.monotonic()
            h = hashlib.sha256()
            remaining = info.raw_length
            while remaining:
                block = stream.read(min(READ_BLOCK, remaining))
                if not block:
                    raise StreamMismatch(
                        f"tar stream ended inside already-uploaded chunk {info.index}")
                h.update(block)
                total_hash.update(block)
                remaining -= len(block)
            if h.hexdigest() != info.raw_sha256:
                raise StreamMismatch(
                    f"tar stream does not match already-uploaded chunk {info.index}")
            offset += info.raw_length
            logger.info("verified chunk %i is already in S3 (%is)", info.index, time.monotonic() - t0)
        return offset
