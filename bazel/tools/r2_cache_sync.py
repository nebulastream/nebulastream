#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["boto3"]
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

"""Uploads a Bazel disk cache to an S3 bucket (e.g. Cloudflare R2) in the layout of Bazel's HTTP cache, so that clients
read it through the bucket's public URL (--config=r2, see .bazelrc).

Usage: r2_cache_sync.py <disk cache dir> [--check]

Fill the disk cache from Buildbarn in a fresh output base, e.g.
  bazel --output_base=/tmp/fill build --config=remote --remote_download_all --disk_cache=<dir> <targets>
An output base that built the targets before takes actions from its local action cache: Bazel then never fetches
their results, they do not reach the disk cache, and readers of the bucket run these actions (e.g. the final link).

The bucket and the credentials come from the environment or from a file named by BAZEL_R2_ENV (default
~/.config/bazel-r2-cache.env): R2_ENDPOINT, R2_BUCKET, R2_PREFIX (default "bazel"), R2_PUBLIC_URL,
AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY. Nothing of it is printed.

Bazel's disk cache keeps entries as <dir>/{ac,cas}/<first two hex digits>/<hash>; the HTTP cache reads
<prefix>/{ac,cas}/<hash>. The script uploads what the bucket does not have yet, the CAS before the action cache (an
action entry never names a missing blob). --check writes and reads one object (S3 API, public URL) and exits.
"""
import concurrent.futures
import os
import sys
import urllib.request
from pathlib import Path

import boto3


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


def remote_keys(config, s3, kind):
    keys = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=config["R2_BUCKET"], Prefix=f"{config['R2_PREFIX']}/{kind}/"):
        keys.update(item["Key"] for item in page.get("Contents", []))
    return keys


def sync(config, s3, cache):
    for kind in ("cas", "ac"):
        present = remote_keys(config, s3, kind)
        local = [p for p in (cache / kind).glob("*/*") if p.is_file()]
        todo = [(p, f"{config['R2_PREFIX']}/{kind}/{p.name}") for p in local]
        todo = [(p, k) for p, k in todo if k not in present]
        size = sum(p.stat().st_size for p, _ in todo)
        print(f"{kind}: {len(local)} local, {len(present)} in the bucket, uploading {len(todo)} ({size / 1e9:.1f} GB)", flush=True)

        def upload(item):
            path, key = item
            s3.upload_file(str(path), config["R2_BUCKET"], key)

        with concurrent.futures.ThreadPoolExecutor(32) as pool:
            for done, _ in enumerate(pool.map(upload, todo), 1):
                if done % 2000 == 0:
                    print(f"  {kind}: {done}/{len(todo)}", flush=True)


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    config = configuration()
    s3 = client(config)
    if "--check" in sys.argv:
        check(config, s3)
        return
    sync(config, s3, Path(sys.argv[1]))


if __name__ == "__main__":
    main()
