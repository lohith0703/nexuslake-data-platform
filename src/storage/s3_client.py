import os
import hashlib
import logging
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]

load_dotenv(ROOT / ".env")

logger = logging.getLogger("nexuslake.storage")


class S3Storage:

    def __init__(self):
        self.bucket = os.environ["S3_BUCKET"]

        self.client = boto3.client(
            "s3",
            endpoint_url=os.environ["S3_ENDPOINT_URL"],
            aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
            aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
            region_name=os.getenv(
                "AWS_DEFAULT_REGION", "us-east-1"
            ),
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                connect_timeout=5,
                read_timeout=30,
                retries={
                    "max_attempts": 3,
                    "mode": "standard"
                }
            )
        )

    def ensure_bucket(self):
        buckets = self.client.list_buckets()["Buckets"]

        if self.bucket not in [b["Name"] for b in buckets]:
            self.client.create_bucket(Bucket=self.bucket)

        logger.info("Bucket ready: %s", self.bucket)

    @staticmethod
    def file_checksum(path):
        checksum = hashlib.sha256()

        with open(path, "rb") as file:
            for chunk in iter(lambda: file.read(1024 * 1024), b""):
                checksum.update(chunk)

        return checksum.hexdigest()

    def upload_file(self, local_path, object_key):
        local_path = Path(local_path)
        checksum = self.file_checksum(local_path)

        self.client.upload_file(
            str(local_path),
            self.bucket,
            object_key,
            ExtraArgs={
                "Metadata": {"sha256": checksum}
            }
        )

        response = self.client.get_object(
            Bucket=self.bucket,
            Key=object_key
        )

        remote_checksum = hashlib.sha256()

        try:
            for chunk in response["Body"].iter_chunks(
                chunk_size=1024 * 1024
            ):
                remote_checksum.update(chunk)
        finally:
            response["Body"].close()

        if remote_checksum.hexdigest() != checksum:
            raise RuntimeError(
                f"Checksum mismatch: {object_key}"
            )

        if response["ContentLength"] != local_path.stat().st_size:
            raise RuntimeError(
                f"File size mismatch: {object_key}"
            )

        logger.info("Uploaded and verified: %s", object_key)

        return {
            "key": object_key,
            "size_bytes": local_path.stat().st_size,
            "sha256": checksum
        }

    def list_objects(self, prefix=""):
        paginator = self.client.get_paginator(
            "list_objects_v2"
        )

        objects = []

        for page in paginator.paginate(
            Bucket=self.bucket,
            Prefix=prefix
        ):
            objects.extend(page.get("Contents", []))

        return objects
