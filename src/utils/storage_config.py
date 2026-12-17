import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]

load_dotenv(ROOT / ".env")


@dataclass(frozen=True)
class StorageConfig:
    backend: str
    bucket: str
    region: str
    endpoint: str | None
    access_key: str | None
    secret_key: str | None

    @property
    def is_local(self):
        return self.backend == "local"

    @classmethod
    def from_env(cls):
        backend = os.getenv("STORAGE_BACKEND", "local").lower()
        bucket = os.environ["S3_BUCKET"].strip()
        region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

        if not bucket:
            raise ValueError("S3_BUCKET cannot be empty")

        if backend == "local":
            endpoint = os.environ["S3_ENDPOINT_URL"]
            parsed = urlparse(endpoint)

            if parsed.hostname not in (
                "localhost",
                "127.0.0.1",
                "::1",
            ):
                raise ValueError("Local storage requires a loopback endpoint")

            if parsed.scheme not in ("http", "https"):
                raise ValueError("Invalid storage endpoint")

            return cls(
                backend=backend,
                bucket=bucket,
                region=region,
                endpoint=endpoint,
                access_key=os.environ["AWS_ACCESS_KEY_ID"],
                secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
            )

        if backend == "aws":
            if os.getenv("ALLOW_AWS_STORAGE") != "true":
                raise RuntimeError(
                    "AWS storage is disabled. Set ALLOW_AWS_STORAGE=true to enable it."
                )

            return cls(
                backend=backend,
                bucket=bucket,
                region=region,
                endpoint=None,
                access_key=None,
                secret_key=None,
            )

        raise ValueError(f"Unsupported storage backend: {backend}")
