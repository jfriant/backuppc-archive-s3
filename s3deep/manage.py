"""s3deep-manage: inspect, prune and restore backups stored in S3 by BackupPC_archiveHost_s3deep."""

import argparse
import hashlib
import logging
import sys
import threading
from datetime import timezone

from botocore.exceptions import ClientError

from . import codec
from .archiver import fmt_bytes
from .config import ConfigError, load_config
from .store import ChunkInfo, Store

logger = logging.getLogger("s3deep")

LIFECYCLE_RULE_ID = "s3deep-abort-incomplete-multipart"
COPY_BLOCK = 1024 * 1024


class ManageError(Exception):
    pass


def _manifest_or_fail(store: Store, host: str, num: int) -> dict:
    manifest = store.get_manifest(host, num)
    if manifest is None:
        raise ManageError(f"{host} #{num} has no manifest (missing or incomplete backup)")
    return manifest


def _chunks(manifest: dict) -> list[ChunkInfo]:
    return [ChunkInfo.from_dict(c) for c in manifest["chunks"]]


# ---- commands -------------------------------------------------------------

def cmd_list(store: Store, args, out):
    hosts = [args.host] if args.host else store.list_hosts()
    if not hosts:
        print("no backups found", file=out)
    for host in hosts:
        print(host, file=out)
        for b in store.list_backups(host):
            status = "complete" if b.complete else "INCOMPLETE"
            date = b.newest.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M") if b.newest else "-"
            print(f"  #{b.num:<6} {status:<10} {b.objects:>5} objects  {fmt_bytes(b.size):>11}  {date} UTC",
                  file=out)


def cmd_verify(store: Store, args, out) -> bool:
    """Check that every chunk in the manifest exists with the recorded size and hash."""
    manifest = _manifest_or_fail(store, args.host, args.num)
    ok = True
    offset = 0
    for info in _chunks(manifest):
        problem = None
        if info.raw_offset != offset:
            problem = f"raw offset {info.raw_offset}, expected {offset}"
        else:
            try:
                head = store.s3.head_object(Bucket=store.bucket, Key=info.key)
            except ClientError as e:
                problem = f"missing ({e.response['Error']['Code']})"
            else:
                meta = head.get("Metadata", {})
                if head["ContentLength"] != info.enc_length:
                    problem = f"size {head['ContentLength']}, expected {info.enc_length}"
                elif meta.get("enc-sha256") != info.enc_sha256:
                    problem = "sha256 in object metadata does not match the manifest"
        offset = info.raw_offset + info.raw_length
        if problem:
            ok = False
            print(f"  chunk {info.index}: {problem}", file=out)
    if offset != manifest["raw_size"]:
        ok = False
        print(f"  chunks cover {offset} bytes, manifest says {manifest['raw_size']}", file=out)
    print(f"{args.host} #{args.num}: {'OK' if ok else 'FAILED'} "
          f"({len(manifest['chunks'])} chunks, {fmt_bytes(manifest['encrypted_size'])})", file=out)
    return ok


def cmd_prune(store: Store, args, out):
    keep = args.keep if args.keep is not None else store.cfg.keep_last
    min_age = args.min_age_days if args.min_age_days is not None else store.cfg.min_age_days
    if keep <= 0:
        raise ManageError("nothing to do: set --keep or [prune] keep_last")
    hosts = [args.host] if args.host else store.list_hosts()
    for host in hosts:
        deleted = store.prune(host, keep, min_age, dry_run=args.dry_run)
        verb = "would delete" if args.dry_run else "deleted"
        print(f"{host}: {verb} {', '.join(f'#{n}' for n in deleted) or 'nothing'}", file=out)


def cmd_delete(store: Store, args, out):
    if not args.yes:
        raise ManageError("deleting is permanent; add --yes to confirm")
    n = store.delete_backup(args.host, args.num)
    print(f"deleted {n} object(s) for {args.host} #{args.num}", file=out)


def cmd_restore_request(store: Store, args, out):
    manifest = _manifest_or_fail(store, args.host, args.num)
    for info in _chunks(manifest):
        try:
            store.s3.restore_object(
                Bucket=store.bucket, Key=info.key,
                RestoreRequest={"Days": args.days, "GlacierJobParameters": {"Tier": args.tier}})
            print(f"  chunk {info.index}: restore requested", file=out)
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code == "RestoreAlreadyInProgress":
                print(f"  chunk {info.index}: restore already in progress", file=out)
            else:
                raise
    print(f"Requested a {args.tier} restore of {len(manifest['chunks'])} chunks for {args.days} days. "
          "Deep Archive takes up to 12 hours (Standard) or 48 hours (Bulk).", file=out)


def restore_state(head: dict) -> str:
    """'ready', 'in-progress', 'not-requested' or 'ready' for non-archived classes."""
    if head.get("StorageClass") not in ("DEEP_ARCHIVE", "GLACIER"):
        return "ready"
    restore = head.get("Restore")
    if not restore:
        return "not-requested"
    return "in-progress" if 'ongoing-request="true"' in restore else "ready"


def cmd_restore_status(store: Store, args, out) -> bool:
    manifest = _manifest_or_fail(store, args.host, args.num)
    counts: dict[str, int] = {}
    for info in _chunks(manifest):
        state = restore_state(store.s3.head_object(Bucket=store.bucket, Key=info.key))
        counts[state] = counts.get(state, 0) + 1
        if args.verbose:
            print(f"  chunk {info.index}: {state}", file=out)
    summary = ", ".join(f"{n} {s}" for s, n in sorted(counts.items()))
    print(f"{args.host} #{args.num}: {summary}", file=out)
    return set(counts) == {"ready"}


def download(store: Store, manifest: dict, dest, cfg):
    """Fetch, verify, decrypt and decompress each chunk, writing the original tar to dest."""
    total = hashlib.sha256()
    for info in _chunks(manifest):
        logger.info("chunk %i/%i (%s)", info.index, len(manifest["chunks"]), fmt_bytes(info.enc_length))
        try:
            body = store.s3.get_object(Bucket=store.bucket, Key=info.key)["Body"]
        except ClientError as e:
            if e.response["Error"]["Code"] == "InvalidObjectState":
                raise ManageError(f"chunk {info.index} is not restored yet; run restore-request "
                                  "and wait for restore-status to report ready") from None
            raise
        dec = codec.decoder(cfg, info.compression)
        raw = hashlib.sha256()
        raw_len = [0]
        reader_error = []

        def pump():
            try:
                while block := dec.stdout.read(COPY_BLOCK):
                    raw.update(block)
                    total.update(block)
                    raw_len[0] += len(block)
                    dest.write(block)
            except BaseException as e:  # noqa: BLE001 - re-raised in the main thread
                reader_error.append(e)

        reader = threading.Thread(target=pump, daemon=True)
        reader.start()
        enc = hashlib.sha256()
        try:
            for block in body.iter_chunks(COPY_BLOCK):
                enc.update(block)
                dec.write(block)
            dec.wait()
        except BaseException:
            dec.kill()
            raise
        finally:
            reader.join()
            dec.stdout.close()
        if reader_error:
            raise reader_error[0]
        if enc.hexdigest() != info.enc_sha256:
            raise ManageError(f"chunk {info.index}: encrypted data does not match its sha256")
        if raw_len[0] != info.raw_length or raw.hexdigest() != info.raw_sha256:
            raise ManageError(f"chunk {info.index}: decrypted data does not match its sha256")
    if total.hexdigest() != manifest["raw_sha256"]:
        raise ManageError("restored tar does not match the manifest's sha256")


def cmd_download(store: Store, args, out):
    manifest = _manifest_or_fail(store, args.host, args.num)
    if args.output == "-":
        download(store, manifest, sys.stdout.buffer, store.cfg)
        sys.stdout.buffer.flush()
    else:
        with open(args.output, "xb") as dest:
            download(store, manifest, dest, store.cfg)
    logger.info("restored %s #%i: %s, sha256 verified", args.host, args.num,
                fmt_bytes(manifest["raw_size"]))


def cmd_init_bucket(store: Store, args, out):
    s3, bucket = store.s3, store.bucket
    s3.put_public_access_block(Bucket=bucket, PublicAccessBlockConfiguration={
        "BlockPublicAcls": True, "IgnorePublicAcls": True,
        "BlockPublicPolicy": True, "RestrictPublicBuckets": True})
    print(f"{bucket}: public access blocked", file=out)
    try:
        rules = s3.get_bucket_lifecycle_configuration(Bucket=bucket)["Rules"]
    except ClientError as e:
        if e.response["Error"]["Code"] != "NoSuchLifecycleConfiguration":
            raise
        rules = []
    rules = [r for r in rules if r.get("ID") != LIFECYCLE_RULE_ID]
    rules.append({
        "ID": LIFECYCLE_RULE_ID,
        "Filter": {"Prefix": store.prefix + "/" if store.prefix else ""},
        "Status": "Enabled",
        "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7},
    })
    s3.put_bucket_lifecycle_configuration(Bucket=bucket, LifecycleConfiguration={"Rules": rules})
    print(f"{bucket}: incomplete multipart uploads are aborted after 7 days", file=out)


# ---- argument parsing -----------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="s3deep-manage", description=__doc__)
    p.add_argument("-c", "--config", help="config file (default: $BACKUPPC_S3DEEP_CONFIG or config.toml)")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("list", help="list hosts and backups")
    s.add_argument("host", nargs="?")

    for name, help_ in (("verify", "check a backup's chunks against its manifest (no download)"),
                        ("restore-status", "show whether a backup's chunks are restored")):
        s = sub.add_parser(name, help=help_)
        s.add_argument("host")
        s.add_argument("num", type=int)

    s = sub.add_parser("prune", help="delete old complete backups")
    s.add_argument("host", nargs="?")
    s.add_argument("--keep", type=int, help="backups to keep per host (default: [prune] keep_last)")
    s.add_argument("--min-age-days", type=int, help="default: [prune] min_age_days")
    s.add_argument("-n", "--dry-run", action="store_true")

    s = sub.add_parser("delete", help="permanently delete one backup")
    s.add_argument("host")
    s.add_argument("num", type=int)
    s.add_argument("--yes", action="store_true", help="confirm deletion")

    s = sub.add_parser("restore-request", help="ask S3 to restore a backup's chunks from Deep Archive")
    s.add_argument("host")
    s.add_argument("num", type=int)
    s.add_argument("--tier", choices=("Bulk", "Standard"), default="Bulk")
    s.add_argument("--days", type=int, default=7, help="how long restored copies stay available")

    s = sub.add_parser("download", help="download, decrypt and verify a restored backup as a tar")
    s.add_argument("host")
    s.add_argument("num", type=int)
    s.add_argument("-o", "--output", required=True, help="tar file to create, or - for stdout")

    sub.add_parser("init-bucket", help="block public access and add the multipart cleanup rule")
    return p


COMMANDS = {
    "list": cmd_list,
    "verify": cmd_verify,
    "prune": cmd_prune,
    "delete": cmd_delete,
    "restore-request": cmd_restore_request,
    "restore-status": cmd_restore_status,
    "download": cmd_download,
    "init-bucket": cmd_init_bucket,
}


def main(argv=None, store: Store | None = None, out=None) -> int:
    args = build_parser().parse_args(argv)
    out = out or sys.stdout
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
        logger.addHandler(handler)
        logger.propagate = False
    logger.setLevel(logging.DEBUG if args.verbose else logging.INFO)
    try:
        if store is None:
            store = Store(load_config(args.config))
        result = COMMANDS[args.command](store, args, out)
    except (ConfigError, ManageError, codec.CodecError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 1 if result is False else 0
