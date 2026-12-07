"""zstd + gpg subprocess pipelines for encoding (archive) and decoding (restore) chunks."""

import os
import subprocess
import tempfile


class CodecError(Exception):
    pass


def gpg_base_cmd(cfg) -> list[str]:
    cmd = [cfg.gpg_path]
    if cfg.gpg_homedir:
        cmd += ["--homedir", cfg.gpg_homedir]
    return cmd


def check_public_key(cfg):
    """Raise CodecError unless the recipient's public key is in the keyring."""
    cmd = gpg_base_cmd(cfg) + ["--batch", "--with-colons", "--list-keys", cfg.gpg_recipient]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True)
    except FileNotFoundError:
        raise CodecError(f"gpg not found at {cfg.gpg_path}") from None
    if proc.returncode != 0:
        raise CodecError(
            f"gpg public key {cfg.gpg_recipient!r} not found in keyring"
            f"{' ' + cfg.gpg_homedir if cfg.gpg_homedir else ''}: {proc.stderr.strip()}")
    # Field 12 of the "pub" record holds the capabilities; an upper-case E means the
    # key as a whole (usually via a subkey) can encrypt.
    if not any(line.startswith("pub:") and "E" in line.split(":")[11]
               for line in proc.stdout.splitlines() if line.count(":") >= 11):
        raise CodecError(f"gpg key {cfg.gpg_recipient!r} has no encryption capability")


def _stage_error(name, proc, errfile):
    errfile.seek(0)
    msg = errfile.read().decode(errors="replace").strip()
    return CodecError(f"{name} exited with status {proc.returncode}: {msg or '(no output)'}")


class _Pipeline:
    """A chain of subprocesses with each stage's stderr captured to a temp file."""

    def __init__(self, stages, stdout):
        self.procs = []
        self.names = []
        self.errfiles = []
        prev_out = subprocess.PIPE  # stdin of the first stage
        try:
            for i, (name, cmd) in enumerate(stages):
                last = i == len(stages) - 1
                err = tempfile.TemporaryFile()
                proc = subprocess.Popen(
                    cmd,
                    stdin=prev_out,
                    stdout=stdout if last else subprocess.PIPE,
                    stderr=err,
                )
                if i > 0:
                    # Only the next stage should hold the read end of the pipe.
                    self.procs[-1].stdout.close()
                self.procs.append(proc)
                self.names.append(name)
                self.errfiles.append(err)
                prev_out = proc.stdout
        except Exception:
            self.kill()
            raise
        self.stdin = self.procs[0].stdin
        self.stdout = self.procs[-1].stdout if stdout == subprocess.PIPE else None

    def write(self, data):
        try:
            self.stdin.write(data)
        except BrokenPipeError:
            self.wait()  # raises the real error from the stage that died
            raise CodecError("pipeline closed its input early") from None

    def wait(self):
        if self.stdin and not self.stdin.closed:
            try:
                self.stdin.close()
            except BrokenPipeError:
                pass
        for proc in self.procs:
            proc.wait()
        try:
            for name, proc, err in zip(self.names, self.procs, self.errfiles):
                if proc.returncode != 0:
                    raise _stage_error(name, proc, err)
        finally:
            for err in self.errfiles:
                err.close()

    def kill(self):
        for proc in self.procs:
            if proc.poll() is None:
                proc.kill()
        for proc in self.procs:
            proc.wait()
        for err in self.errfiles:
            err.close()


def encoder(cfg, out_path) -> _Pipeline:
    """raw tar bytes on .stdin -> [zstd] -> gpg --encrypt -> out_path"""
    gpg = gpg_base_cmd(cfg) + [
        "--batch", "--no-tty", "--quiet", "--yes",
        "--trust-model", "always",
        "--compress-algo", "none",
        "--recipient", cfg.gpg_recipient,
        "--output", os.fspath(out_path),
        "--encrypt",
    ]
    stages = []
    if cfg.compression == "zstd":
        stages.append(("zstd", [cfg.zstd_path, "-q", "-c", f"-{cfg.zstd_level}", f"-T{cfg.zstd_threads}"]))
    stages.append(("gpg", gpg))
    return _Pipeline(stages, stdout=subprocess.DEVNULL)


def decoder(cfg, compression: str) -> _Pipeline:
    """encrypted bytes on .stdin -> gpg --decrypt -> [zstd -d] -> .stdout"""
    gpg = gpg_base_cmd(cfg) + ["--quiet", "--decrypt"]
    stages = [("gpg", gpg)]
    if compression == "zstd":
        stages.append(("zstd", [cfg.zstd_path, "-q", "-d", "-c"]))
    return _Pipeline(stages, stdout=subprocess.PIPE)
