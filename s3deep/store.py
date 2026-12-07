"""S3 layout and operations.

Layout:  <prefix>/<host>/<backupNum>/chunk-00001.tar.zst.gpg   (DEEP_ARCHIVE)
                                     ...
                                     manifest.json              (STANDARD)

A backup is complete only once its manifest exists; the manifest is written last.
Each chunk object carries metadata describing which slice of the raw tar stream it
holds, so an interrupted upload can be resumed by asking S3 what is already there.
"""

import json
import logging
import re
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone

import boto3
from boto3.exceptions import S3UploadFailedError
from boto3.s3.transfer import TransferConfig
from botocore.config import Config as BotoConfig
from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger("s3deep")

MANIFEST_NAME = "manifest.json"
MANIFEST_FORMAT = "backuppc-s3deep/1"
CHUNK_RE = re.compile(r"^chunk-(\d{5,})\.tar(\.zst)?\.gpg$")


def chunk_name(index: int, compression: str) -> str:
    ext = ".tar.zst.gpg" if compression == "zstd" else ".tar.gpg"
    return f"chunk-{index:05d}{ext}"


@dataclass
class ChunkInfo:
    index: int
    key: str
    compression: str
    raw_offset: int
    raw_length: int
    raw_sha256: str
    enc_length: int
    enc_sha256: str

    def to_metadata(self) -> dict:
        return {
            "chunk-index": str(self.index),
            "compression": self.compression,
            "raw-offset": str(self.raw_offset),
            "raw-length": str(self.raw_length),
            "raw-sha256": self.raw_sha256,
            "enc-length": str(self.enc_length),
            "enc-sha256": self.enc_sha256,
        }

    @classmethod
    def from_metadata(cls, key: str, meta: dict) -> "ChunkInfo":
        return cls(
            index=int(meta["chunk-index"]),
            key=key,
            compression=meta["compression"],
            raw_offset=int(meta["raw-offset"]),
            raw_length=int(meta["raw-length"]),
            raw_sha256=meta["raw-sha256"],
            enc_length=int(meta["enc-length"]),
            enc_sha256=meta["enc-sha256"],
        )

    to_dict = asdict

    @classmethod
    def from_dict(cls, d: dict) -> "ChunkInfo":
        return cls(**{k: d[k] for k in cls.__dataclass_fields__})


@dataclass
class BackupSummary:
    host: str
    num: int
    complete: bool
    objects: int
    size: int
    oldest: datetime | None
    newest: datetime | None


class Store:
    def __init__(self, cfg, client=None):
        self.cfg = cfg
        self.bucket = cfg.bucket
        self.prefix = cfg.prefix.strip("/")
        if client is None:
            session = boto3.Session(profile_name=cfg.profile, region_name=cfg.region)
            client = session.client(
                "s3",
                endpoint_url=cfg.endpoint_url,
                config=BotoConfig(retries={"max_attempts": 10, "mode": "adaptive"}),
            )
        self.s3 = client
        self.transfer_config = TransferConfig(
            multipart_threshold=cfg.part_size,
            multipart_chunksize=cfg.part_size,
            max_concurrency=cfg.upload_concurrency,
            use_threads=True,
        )

    # ---- key layout -------------------------------------------------------

    def _join(self, *parts) -> str:
        return "/".join(p for p in (self.prefix, *parts) if p)

    def host_prefix(self, host: str) -> str:
        return self._join(host) + "/"

    def backup_prefix(self, host: str, num: int) -> str:
        return self._join(host, str(num)) + "/"

    def chunk_key(self, host: str, num: int, index: int, compression: str) -> str:
        return self.backup_prefix(host, num) + chunk_name(index, compression)

    def manifest_key(self, host: str, num: int) -> str:
        return self.backup_prefix(host, num) + MANIFEST_NAME

    # ---- listing ----------------------------------------------------------

    def list_objects(self, prefix: str) -> list[dict]:
        paginator = self.s3.get_paginator("list_objects_v2")
        out = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            out.extend(page.get("Contents", []))
        return out

    def _list_subdirs(self, prefix: str) -> list[str]:
        paginator = self.s3.get_paginator("list_objects_v2")
        out = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix, Delimiter="/"):
            for cp in page.get("CommonPrefixes", []):
                out.append(cp["Prefix"][len(prefix):].rstrip("/"))
        return out

    def list_hosts(self) -> list[str]:
        root = self._join() + "/" if self.prefix else ""
        return sorted(self._list_subdirs(root))

    def list_backups(self, host: str) -> list[BackupSummary]:
        hp = self.host_prefix(host)
        grouped: dict[int, list[dict]] = {}
        for obj in self.list_objects(hp):
            num_str, _, _ = obj["Key"][len(hp):].partition("/")
            if num_str.isdigit():
                grouped.setdefault(int(num_str), []).append(obj)
        out = []
        for num, objs in sorted(grouped.items()):
            dates = [o["LastModified"] for o in objs]
            out.append(BackupSummary(
                host=host,
                num=num,
                complete=any(o["Key"].endswith("/" + MANIFEST_NAME) for o in objs),
                objects=len(objs),
                size=sum(o["Size"] for o in objs),
                oldest=min(dates),
                newest=max(dates),
            ))
        return out

    # ---- manifest ---------------------------------------------------------

    def get_manifest(self, host: str, num: int) -> dict | None:
        try:
            resp = self.s3.get_object(Bucket=self.bucket, Key=self.manifest_key(host, num))
        except ClientError as e:
            if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
                return None
            raise
        return json.loads(resp["Body"].read())

    def put_manifest(self, host: str, num: int, manifest: dict):
        self.s3.put_object(
            Bucket=self.bucket,
            Key=self.manifest_key(host, num),
            Body=json.dumps(manifest, indent=2).encode(),
            ContentType="application/json",
            StorageClass="STANDARD",
        )

    # ---- chunks -----------------------------------------------------------

    def existing_chunks(self, host: str, num: int) -> list[ChunkInfo]:
        """Return the uploaded chunks that form a contiguous prefix of the tar stream.

        Anything else under the backup's prefix (gaps, stale chunks from an earlier
        attempt, objects without our metadata) is deleted so it cannot be mistaken
        for part of this backup later.
        """
        bp = self.backup_prefix(host, num)
        found: dict[int, ChunkInfo] = {}
        stray = []
        for obj in self.list_objects(bp):
            name = obj["Key"][len(bp):]
            if name == MANIFEST_NAME:
                continue
            m = CHUNK_RE.match(name)
            if not m:
                stray.append(obj["Key"])
                continue
            head = self.s3.head_object(Bucket=self.bucket, Key=obj["Key"])
            try:
                info = ChunkInfo.from_metadata(obj["Key"], head.get("Metadata", {}))
            except (KeyError, ValueError):
                stray.append(obj["Key"])
                continue
            if info.index != int(m.group(1)) or head["ContentLength"] != info.enc_length \
                    or info.index in found:
                stray.append(obj["Key"])
                continue
            found[info.index] = info

        good = []
        offset = 0
        for index in sorted(found):
            info = found[index]
            if index == len(good) + 1 and info.raw_offset == offset:
                good.append(info)
                offset += info.raw_length
            else:
                stray.append(info.key)
        if stray:
            logger.warning("removing %i stale object(s) under %s", len(stray), bp)
            self.delete_keys(stray)
        return good

    def upload_chunk(self, path, info: ChunkInfo):
        extra = {
            "StorageClass": self.cfg.storage_class,
            "Metadata": info.to_metadata(),
            "ContentType": "application/pgp-encrypted",
            "ChecksumAlgorithm": "SHA256",
        }
        attempts = max(1, self.cfg.upload_retries)
        for attempt in range(1, attempts + 1):
            try:
                self.s3.upload_file(str(path), self.bucket, info.key,
                                    ExtraArgs=extra, Config=self.transfer_config)
                head = self.s3.head_object(Bucket=self.bucket, Key=info.key)
                if head["ContentLength"] != info.enc_length:
                    raise UploadVerifyError(
                        f"{info.key}: uploaded size {head['ContentLength']} != local {info.enc_length}")
                return
            except (BotoCoreError, ClientError, S3UploadFailedError, UploadVerifyError, OSError) as e:
                if attempt == attempts:
                    raise
                delay = min(300, 2 ** (attempt + 2))
                logger.warning("upload of %s failed (%s); retry %i/%i in %is",
                               info.key, e, attempt, attempts - 1, delay)
                time.sleep(delay)

    def abort_incomplete_uploads(self, prefix: str):
        paginator = self.s3.get_paginator("list_multipart_uploads")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for up in page.get("Uploads", []):
                logger.info("aborting incomplete multipart upload of %s", up["Key"])
                self.s3.abort_multipart_upload(Bucket=self.bucket, Key=up["Key"], UploadId=up["UploadId"])

    # ---- deletion & pruning -----------------------------------------------

    def delete_keys(self, keys: list[str]):
        for i in range(0, len(keys), 1000):
            batch = [{"Key": k} for k in keys[i:i + 1000]]
            resp = self.s3.delete_objects(Bucket=self.bucket, Delete={"Objects": batch, "Quiet": True})
            errors = resp.get("Errors", [])
            if errors:
                raise RuntimeError(f"failed to delete {len(errors)} object(s), first: {errors[0]}")

    def delete_backup(self, host: str, num: int) -> int:
        bp = self.backup_prefix(host, num)
        self.abort_incomplete_uploads(bp)
        keys = [o["Key"] for o in self.list_objects(bp)]
        # Remove the manifest first so a partially deleted backup never looks complete.
        manifest = self.manifest_key(host, num)
        if manifest in keys:
            self.delete_keys([manifest])
        self.delete_keys([k for k in keys if k != manifest])
        return len(keys)

    def prune(self, host: str, keep_last: int, min_age_days: int, dry_run=False,
              now: datetime | None = None) -> list[int]:
        """Delete complete backups beyond the newest `keep_last`.

        A backup is only deleted once its newest object is at least `min_age_days`
        old, to avoid Deep Archive's early-deletion charge (180 days minimum).
        Incomplete backups are never pruned automatically.
        """
        if keep_last <= 0:
            return []
        now = now or datetime.now(timezone.utc)
        complete = [b for b in self.list_backups(host) if b.complete]
        complete.sort(key=lambda b: b.num, reverse=True)
        deleted = []
        for b in complete[keep_last:]:
            eligible_at = b.newest + timedelta(days=min_age_days)
            if eligible_at > now:
                logger.info("prune: keeping %s #%i until %s (minimum storage age %i days)",
                            host, b.num, eligible_at.date(), min_age_days)
                continue
            if dry_run:
                logger.info("prune: would delete %s #%i (%i objects)", host, b.num, b.objects)
            else:
                n = self.delete_backup(host, b.num)
                logger.info("prune: deleted %s #%i (%i objects)", host, b.num, n)
            deleted.append(b.num)
        return deleted


class UploadVerifyError(Exception):
    pass
