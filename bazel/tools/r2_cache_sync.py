#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["boto3", "grpcio", "zstandard"]
# ///
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Copies the results of a Buildbarn build into an S3 bucket (e.g. Cloudflare R2) in the layout of Bazel's HTTP cache,
so that clients read them through the bucket's public URL (--config=r2, see .bazelrc). bazel/tools/r2_cache_fill.sh
runs the build and this script per configuration.

Usage: r2_cache_sync.py --exec-log <compact execution log> [--remote grpc://localhost:8980] [--max-blob-size <MB>]
       r2_cache_sync.py --check

The execution log (--execution_log_compact_file) of a build with --config=remote names the cache key of every action.
Its result (ActionCache) and output blobs (ByteStream) stream from Buildbarn to the bucket, without local copies; what
the bucket has is skipped, unless it is older than --refresh-after (default 1 day): the bucket's lifecycle rule deletes
objects by age. Blobs go before the action entry that names them. --max-blob-size skips actions with a
larger output (e.g. linked binaries): readers run them. The build must run in a fresh output base: an output base that
built the targets before takes actions from its local action cache, and these are not in the log.

The bucket and the credentials come from the environment or from a file named by BAZEL_R2_ENV (default
~/.config/bazel-r2-cache.env): R2_ENDPOINT, R2_BUCKET, R2_PREFIX (default "bazel"), R2_PUBLIC_URL,
AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY. Nothing of it is printed. --check writes and reads one object (S3 API,
public URL) and exits.
"""
import argparse
import concurrent.futures
import datetime
import io
import os
import sys
import threading
import urllib.request
from pathlib import Path

import boto3
import grpc
import zstandard

# --- Protocol buffers: the few fields used here, decoded by hand ---------------------------------------------------


def _varint(buf, pos):
    result = shift = 0
    while True:
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if byte < 0x80:
            return result, pos
        shift += 7


def _fields(buf):
    """(field number, value): int for varints, bytes for length-delimited fields; fixed-size fields skipped."""
    pos = 0
    while pos < len(buf):
        key, pos = _varint(buf, pos)
        number, wire = key >> 3, key & 7
        if wire == 0:
            value, pos = _varint(buf, pos)
        elif wire == 2:
            length, pos = _varint(buf, pos)
            value, pos = bytes(buf[pos:pos + length]), pos + length
        elif wire == 1:
            pos += 8
            continue
        elif wire == 5:
            pos += 4
            continue
        else:
            raise ValueError("unsupported wire type %d" % wire)
        yield number, value


def _encode_varint(value):
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        out.append(byte | (0x80 if value else 0))
        if not value:
            return bytes(out)


def _encode_field(number, value):
    if isinstance(value, int):
        return _encode_varint(number << 3) + _encode_varint(value)
    return _encode_varint(number << 3 | 2) + _encode_varint(len(value)) + value


def _digest(buf):
    """Digest {hash = 1; size_bytes = 2} -> (hash, size)."""
    fields = dict(_fields(buf))
    return fields.get(1, b"").decode(), fields.get(2, 0)


def _encode_digest(digest):
    return _encode_field(1, digest[0].encode()) + _encode_field(2, digest[1])


def action_digests(path):
    """The cache keys of the remote-cacheable spawns of a compact execution log (zstd; length-delimited ExecLogEntry:
    spawn = 7; Spawn: remote_cacheable = 15, digest = 16)."""
    with open(path, "rb") as f:
        data = zstandard.ZstdDecompressor().stream_reader(f).read()
    digests = set()
    pos = 0
    while pos < len(data):
        length, pos = _varint(data, pos)
        entry = data[pos:pos + length]
        pos += length
        for number, value in _fields(entry):
            if number == 7:
                spawn = dict(_fields(value))
                if spawn.get(15) and 16 in spawn:
                    digests.add(_digest(spawn[16]))
    return digests


def result_blobs(action_result, read_blob):
    """The blobs that an ActionResult names: output files (2: OutputFile.digest = 2), output directories
    (3: OutputDirectory.tree_digest = 3, and the files of the Tree), stdout (6) and stderr (8)."""
    blobs = []
    for number, value in _fields(action_result):
        if number == 2:
            blobs += [_digest(v) for n, v in _fields(value) if n == 2]
        elif number == 3:
            for n, v in _fields(value):
                if n == 3:
                    tree = _digest(v)
                    blobs.append(tree)
                    # Tree: root = 1, children = 2 (Directory: files = 1, FileNode.digest = 2).
                    for _, directory in _fields(read_blob(tree)):
                        for fn, node in _fields(directory):
                            if fn == 1:
                                blobs += [_digest(d) for dn, d in _fields(node) if dn == 2]
        elif number in (6, 8):
            blobs.append(_digest(value))
    return [b for b in blobs if b[1] > 0]


# --- Buildbarn (REAPI over gRPC, without generated code) -----------------------------------------------------------


class Remote:
    def __init__(self, target):
        options = [("grpc.max_receive_message_length", 1 << 30)]
        self.channel = grpc.insecure_channel(target.removeprefix("grpc://"), options=options)
        identity = lambda x: x  # noqa: E731
        self._get_action_result = self.channel.unary_unary(
            "/build.bazel.remote.execution.v2.ActionCache/GetActionResult",
            request_serializer=identity, response_deserializer=identity)
        self._read = self.channel.unary_stream(
            "/google.bytestream.ByteStream/Read", request_serializer=identity, response_deserializer=identity)

    def action_result(self, digest):
        """The serialized ActionResult, or None if Buildbarn does not have it."""
        try:
            return self._get_action_result(_encode_field(2, _encode_digest(digest)))
        except grpc.RpcError as error:
            if error.code() == grpc.StatusCode.NOT_FOUND:
                return None
            raise

    def chunks(self, digest):
        request = _encode_field(1, ("blobs/%s/%d" % digest).encode())
        for response in self._read(request):
            for number, value in _fields(response):
                if number == 10:
                    yield value

    def blob(self, digest):
        return b"".join(self.chunks(digest))


class _Stream(io.RawIOBase):
    """A blob's chunks as a file for boto3's (multipart) upload."""

    def __init__(self, chunks):
        self.chunks = chunks
        self.rest = b""

    def readable(self):
        return True

    def readinto(self, buffer):
        while not self.rest:
            self.rest = next(self.chunks, None)
            if self.rest is None:
                self.rest = b""
                return 0
        n = min(len(buffer), len(self.rest))
        buffer[:n] = self.rest[:n]
        self.rest = self.rest[n:]
        return n


# --- The bucket ----------------------------------------------------------------------------------------------------


def configuration():
    values = dict(os.environ)
    path = Path(os.environ.get("BAZEL_R2_ENV", "~/.config/bazel-r2-cache.env")).expanduser()
    if path.is_file():
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                values.setdefault(key.strip(), value.strip())
    missing = [k for k in ("R2_ENDPOINT", "R2_BUCKET", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY") if not values.get(k)]
    if missing:
        sys.exit(f"missing configuration: {', '.join(missing)} (environment or {path})")
    values.setdefault("R2_PREFIX", "bazel")
    return values


def client(config):
    return boto3.client(
        "s3",
        endpoint_url=config["R2_ENDPOINT"],
        aws_access_key_id=config["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=config["AWS_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


def check(config, s3):
    key = f"{config['R2_PREFIX']}/check/hello"
    s3.put_object(Bucket=config["R2_BUCKET"], Key=key, Body=b"hello from bazel")
    print("write (S3 API): ok")
    if config.get("R2_PUBLIC_URL"):
        # Cloudflare rejects urllib's default User-Agent with 403.
        request = urllib.request.Request(f"{config['R2_PUBLIC_URL']}/{key}", headers={"User-Agent": "r2-cache-sync"})
        with urllib.request.urlopen(request) as response:
            print("read (public URL):", "ok" if response.read() == b"hello from bazel" else "content differs")
    s3.delete_object(Bucket=config["R2_BUCKET"], Key=key)


def bucket_hashes(config, s3, kind, refresh_after):
    """The entries of the bucket, without those older than refresh_after: the bucket's lifecycle rule deletes objects
    by age, so an entry that this copy uses again is written again, before the rule deletes it."""
    prefix = f"{config['R2_PREFIX']}/{kind}/"
    oldest = datetime.datetime.now(datetime.timezone.utc) - refresh_after
    hashes = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=config["R2_BUCKET"], Prefix=prefix):
        hashes.update(item["Key"][len(prefix):] for item in page.get("Contents", []) if item["LastModified"] >= oldest)
    return hashes


def sync(config, s3, remote, digests, max_blob_size, refresh_after):
    bucket, prefix = config["R2_BUCKET"], config["R2_PREFIX"]
    in_ac = bucket_hashes(config, s3, "ac", refresh_after)
    in_cas = bucket_hashes(config, s3, "cas", refresh_after)
    todo = [d for d in digests if d[0] not in in_ac]
    print(f"actions: {len(digests)} in the log, {len(digests) - len(todo)} in the bucket, copying {len(todo)}", flush=True)
    lock = threading.Lock()
    counts = {"copied": 0, "too large": 0, "not in Buildbarn": 0}
    uploaded = {"blobs": 0, "bytes": 0}

    def copy(action):
        result = remote.action_result(action)
        if result is None:
            with lock:
                counts["not in Buildbarn"] += 1
            return
        blobs = result_blobs(result, remote.blob)
        if max_blob_size and any(size > max_blob_size for _, size in blobs):
            with lock:
                counts["too large"] += 1
            return
        for blob in blobs:
            with lock:
                if blob[0] in in_cas:
                    continue
                in_cas.add(blob[0])
            s3.upload_fileobj(_Stream(remote.chunks(blob)), bucket, f"{prefix}/cas/{blob[0]}")
            with lock:
                uploaded["blobs"] += 1
                uploaded["bytes"] += blob[1]
        s3.put_object(Bucket=bucket, Key=f"{prefix}/ac/{action[0]}", Body=result)
        with lock:
            counts["copied"] += 1

    with concurrent.futures.ThreadPoolExecutor(32) as pool:
        for done, _ in enumerate(pool.map(copy, todo), 1):
            if done % 2000 == 0:
                print(f"  {done}/{len(todo)}", flush=True)
    print("actions: " + ", ".join(f"{v} {k}" for k, v in counts.items()) +
          f"; blobs uploaded: {uploaded['blobs']} ({uploaded['bytes'] / 1e9:.1f} GB)", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--exec-log", help="compact execution log of the build (--execution_log_compact_file)")
    parser.add_argument("--remote", default="grpc://localhost:8980", help="Buildbarn's endpoint")
    parser.add_argument("--max-blob-size", type=float, default=0, help="skip actions with a larger output (MB)")
    parser.add_argument("--refresh-after", type=float, default=1,
                        help="write bucket entries older than this again (days; below the lifecycle rule's age)")
    parser.add_argument("--check", action="store_true", help="write and read one object, then exit")
    args = parser.parse_args()
    config = configuration()
    s3 = client(config)
    if args.check:
        check(config, s3)
        return
    if not args.exec_log:
        parser.error("--exec-log is required")
    sync(config, s3, Remote(args.remote), action_digests(args.exec_log), int(args.max_blob_size * 1e6),
         datetime.timedelta(days=args.refresh_after))


if __name__ == "__main__":
    main()
