BackupPC archives to S3 Deep Archive
====================================

`BackupPC_archiveHost_s3deep` connects [BackupPC](https://backuppc.github.io/backuppc/)'s
[archive function](https://backuppc.github.io/backuppc/BackupPC.html#Archive-functions)
to Amazon S3 with the `DEEP_ARCHIVE` storage class. It streams each backup:

    BackupPC_tarCreate ─► split into chunks ─► zstd ─► gpg --encrypt ─► spool ─► S3

- **Bounded disk use.** Only `buffer_chunks` encrypted chunks are ever on disk (by
  default 3 × 16 GiB), however large the backup.
- **Bounded memory.** Upload memory is about `part_size_mib × concurrency` (512 MiB by
  default). zstd and gpg stream their data.
- **Resumable.** Each chunk is compressed and encrypted on its own and uploaded as one
  S3 object. If a run is interrupted, the next run skips the chunks already in S3,
  checking with SHA-256 that the regenerated tar stream still matches them. If it no
  longer matches, the backup starts over.
- **Public-key encryption.** The server only has the gpg *public* key. The private key,
  needed only to restore, stays somewhere else.
- **Complete or not at all.** A `manifest.json`, written last, lists every chunk with
  its sizes and SHA-256 sums. Backups without a manifest are incomplete.
- **Pruning.** After each successful archive, older backups of that host are deleted
  (keeping `keep_last`), but never before Deep Archive's 180-day minimum storage charge
  has been paid.

S3 layout:

    s3://<bucket>/<prefix>/<host>/<backupNum>/chunk-00001.tar.zst.gpg   (DEEP_ARCHIVE)
                                               chunk-00002.tar.zst.gpg
                                               ...
                                               manifest.json             (STANDARD)

The examples below assume the [Docker BackupPC](https://github.com/adferrand/docker-backuppc)
image, with the host folder `/srv/backuppc` mounted in the container at
`/data/backuppc`, and this project in `/home/backuppc/backuppc-archive-s3` (which is
persistent). **Every path in BackupPC's settings and in `config.toml` must be the
path inside the container.**


Installation
------------

Run these inside the container (`docker exec -it -u backuppc <container> sh`) unless
noted.

### 1. Dependencies

```sh
# as root in the container
apk add zstd
```

`apk` packages are lost when the container is recreated from a new image, so add
`zstd` to your image (or re-run this) after upgrades. If it is missing, the archive
fails at once with a clear message. You can also set `[compression] method = "none"`.

```sh
cd /home/backuppc/backuppc-archive-s3
python3 -m venv venv
venv/bin/pip install -r requirements.txt
```

The scripts' `#!` line points at `/home/backuppc/backuppc-archive-s3/venv/bin/python3`.
If an image upgrade changes the Python version, recreate the venv.

### 2. The gpg key

On a **different, trusted machine**, create a key and export its public half:

```sh
gpg --quick-generate-key "BackupPC archive" default default never
gpg --list-keys "BackupPC archive"                # note the 40-character fingerprint
gpg --export --armor <FINGERPRINT> > backuppc-archive.pub.asc
gpg --export-secret-keys --armor <FINGERPRINT> > backuppc-archive.secret.asc
```

Keep `backuppc-archive.secret.asc` and its passphrase safe in at least two places
(e.g. a password manager and offline media). **Without it the archives cannot be
restored.**

Copy only `backuppc-archive.pub.asc` to the BackupPC server and import it as the
`backuppc` user:

```sh
gpg --import backuppc-archive.pub.asc
```

### 3. AWS

Create a bucket, and an IAM user for BackupPC with a policy like this one (replace
`BUCKET`; the bucket-level actions in the second statement are needed only by
`s3deep-manage init-bucket`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow",
     "Action": ["s3:ListBucket", "s3:ListBucketMultipartUploads"],
     "Resource": "arn:aws:s3:::BUCKET"},
    {"Effect": "Allow",
     "Action": ["s3:GetLifecycleConfiguration", "s3:PutLifecycleConfiguration",
                "s3:PutBucketPublicAccessBlock"],
     "Resource": "arn:aws:s3:::BUCKET"},
    {"Effect": "Allow",
     "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject", "s3:RestoreObject",
                "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
     "Resource": "arn:aws:s3:::BUCKET/*"}
  ]
}
```

Put its keys in `/home/backuppc/.aws/credentials` (`chmod 600`):

```ini
[default]
aws_access_key_id = ...
aws_secret_access_key = ...
```

### 4. Configuration

```sh
cp config.example.toml config.toml
```

Edit `config.toml`: at least `bucket`, `region` and the gpg `recipient` fingerprint.
Each setting is explained in the file. Then prepare the bucket (this blocks public
access and adds a lifecycle rule that cleans up abandoned multipart uploads, which S3
otherwise bills for quietly):

```sh
./s3deep-manage init-bucket
```

### 5. BackupPC

Add an archive host (e.g. `archives3`) and set, on its **Xfer** tab:

    XferMethod:        archive
    ArchiveDest:       /data/backuppc/archive
    ArchiveComp:       none
    ArchiveSplit:      0
    ArchiveClientCmd:  /home/backuppc/backuppc-archive-s3/BackupPC_archiveHost_s3deep $tarCreatePath $splitpath $parpath $host $backupnumber $compression $compext $splitsize $archiveloc $parfile *

and on **Backup Settings**, `ClientTimeout: 720000`. Create the `ArchiveDest` folder
(`mkdir -p /data/backuppc/archive`). It is used as the spool unless `[spool] dir` is
set. `ArchiveComp` and `ArchiveSplit` are ignored, because compression and chunk size
come from `config.toml`.

Progress is written to the archive job's log in the BackupPC web interface, and to
`archive_run.log` in `[log] dir`.


Managing and restoring backups
------------------------------

```sh
./s3deep-manage list [HOST]               # hosts, backups, sizes, complete or not
./s3deep-manage verify HOST NUM           # check every chunk against the manifest (no download)
./s3deep-manage prune [HOST] --dry-run    # what pruning would delete
./s3deep-manage delete HOST NUM --yes     # delete one backup, e.g. an abandoned incomplete one
```

Restoring is done on a machine that has the **private** key, this project, and a
`config.toml` (its `gpg` and `s3` settings are the ones used):

```sh
./s3deep-manage restore-request HOST NUM            # Bulk tier (up to 48 h); --tier Standard is ~12 h
./s3deep-manage restore-status HOST NUM             # repeat until all chunks are "ready"
./s3deep-manage download HOST NUM -o HOST-NUM.tar   # or: -o - | tar -x -C /restore/here
```

`download` checks the SHA-256 of every chunk, encrypted and decrypted, and of the
whole tar. gpg asks for the private key's passphrase through its usual pinentry. The
restored copies stay available for `--days` (default 7).

Without this tool, a chunk can be restored by hand with
`gpg --decrypt chunk-00001.tar.zst.gpg | zstd -d`. Concatenating the chunks in order
produces the original tar.


Legacy Glacier vault archives
-----------------------------

`manage_archive.py` manages archives uploaded to Glacier *vaults* by the previous
version of this project (inventory jobs, listing, deleting). Keep it until those
archives have been deleted. Those archives were encrypted with the old gpg symmetric
passphrase.


Development
-----------

```sh
python3 -m venv venv && venv/bin/pip install -r requirements-dev.txt
venv/bin/python -m pytest tests
```

The tests need `gpg` and `zstd` on the PATH. S3 is simulated with
[moto](https://github.com/getmoto/moto).


History
-------

Originally written by Ryan S. Tucker as `BackupPC_archiveHost_s3`, later adapted for
Glacier vaults, and rewritten in 2026 for streaming, resumable uploads to S3 Deep
Archive. See `COPYRIGHT`.
