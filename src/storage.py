import argparse
import json
import os
import secrets
import subprocess
import time
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from botocore.config import Config
from pyiceberg.catalog import load_catalog
from pyiceberg.transforms import MonthTransform


ROOT = Path(__file__).resolve().parents[1]
BUCKET = "hh-hw6"


def dump(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n")


def credentials():
    return json.loads((ROOT / ".work/credentials.json").read_text())


def s3_client():
    c = credentials()
    return boto3.client("s3", endpoint_url=c["endpoint"], aws_access_key_id=c["access"],
                        aws_secret_access_key=c["secret"], region_name="us-east-1",
                        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                                      request_checksum_calculation="when_required",
                                      response_checksum_validation="when_required"))


def utf8_environment(values):
    result = {}
    for key, value in values.items():
        try:
            key.encode("utf-8")
            value.encode("utf-8")
        except UnicodeEncodeError:
            continue
        result[key] = value
    return result


def start_rustfs(binary: Path):
    work = ROOT / "work"
    work.mkdir(exist_ok=True)
    cp = ROOT / ".work/credentials.json"
    cp.parent.mkdir(exist_ok=True)
    if not cp.exists():
        dump(cp, {"endpoint": "http://127.0.0.1:9100", "access": "homework6-local",
                  "secret": secrets.token_hex(24)})
        cp.chmod(0o600)
    client = s3_client()
    try:
        client.list_buckets()
        print("RustFS уже доступен на 127.0.0.1:9100", flush=True)
        return
    except client.exceptions.ClientError:
        raise
    except Exception:
        pass
    c = credentials()
    disks = [work / "rustfs" / f"disk{i}" for i in range(1, 5)]
    for disk in disks:
        disk.mkdir(parents=True, exist_ok=True)
    env = utf8_environment(os.environ) | {"RUSTFS_ACCESS_KEY": c["access"], "RUSTFS_SECRET_KEY": c["secret"],
        "RUSTFS_STORAGE_CLASS_STANDARD": "EC:2", "RUSTFS_ERASURE_SET_DRIVE_COUNT": "4",
        "RUSTFS_UNSAFE_BYPASS_DISK_CHECK": "true", "RUSTFS_OBS_LOG_DIRECTORY": str(work / "server-logs")}
    command = [str(binary.resolve()), "server", "--address", "127.0.0.1:9100",
               "--console-enable", "--console-address", "127.0.0.1:9101", *[disk.name for disk in disks]]
    with (work / "rustfs.log").open("ab") as log:
        process = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True, cwd=work / "rustfs")
    (work / "rustfs.pid").write_text(str(process.pid))
    for _ in range(120):
        if process.poll() is not None:
            raise RuntimeError((work / "rustfs.log").read_text()[-3000:])
        try:
            client.list_buckets()
            print("RustFS готов: S3 127.0.0.1:9100, консоль 127.0.0.1:9101", flush=True)
            return
        except Exception:
            time.sleep(0.5)
    raise TimeoutError("RustFS не запустился за 60 секунд")


def catalog(database: Path):
    database.parent.mkdir(parents=True, exist_ok=True)
    c = credentials()
    return load_catalog("hw6", **{
        "type": "sql", "uri": f"sqlite:///{database.resolve()}",
        "warehouse": f"s3://{BUCKET}/warehouse", "s3.endpoint": c["endpoint"],
        "s3.access-key-id": c["access"], "s3.secret-access-key": c["secret"],
        "s3.region": "us-east-1", "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "s3.force-virtual-addressing": "false",
    })


def create_table(cat, name: str, schema: pa.Schema, prefix: str, monthly=False):
    namespace, table_name = name.split(".")
    cat.create_namespace_if_not_exists(namespace)
    table = cat.create_table(name, schema=schema,
        location=f"s3://{BUCKET}/{prefix}/{namespace}/{table_name}",
        properties={"format-version": "2", "write.format.default": "parquet",
                    "write.target-file-size-bytes": str(64 * 1024 * 1024)})
    if monthly:
        with table.update_spec() as update:
            update.add_field("published_at", MonthTransform(), "published_month")
    return table


def to_spark(spark, table, destination: Path, ref: str | None = None):
    # Файлы выбирает Iceberg по манифестам нужного снимка, а не по содержимому папки.
    snapshot_id = table.snapshot_by_name(ref).snapshot_id if ref else None
    scan = table.scan(snapshot_id=snapshot_id)
    destination.parent.mkdir(parents=True, exist_ok=True)
    reader = scan.to_arrow_batch_reader()
    with pq.ParquetWriter(destination, reader.schema) as writer:
        for batch in reader:
            writer.write_batch(batch)
    return spark.read.parquet(str(destination))


def from_spark(frame, destination: Path):
    frame.coalesce(4).write.mode("overwrite").parquet(str(destination))
    return ds.dataset(destination, format="parquet", exclude_invalid_files=True).to_table()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    start_rustfs(args.binary)
