from unittest.mock import patch

import pytest

from src.storage.s3_client import S3Storage
from src.utils.storage_config import StorageConfig


@pytest.fixture
def local_env(monkeypatch):
    values = {
        "STORAGE_BACKEND": "local",
        "ALLOW_AWS_STORAGE": "false",
        "S3_BUCKET": "nexuslake-test",
        "S3_ENDPOINT_URL": "http://localhost:9100",
        "AWS_ACCESS_KEY_ID": "test-access-key",
        "AWS_SECRET_ACCESS_KEY": "test-secret-key",
        "AWS_DEFAULT_REGION": "us-east-1",
    }

    for key, value in values.items():
        monkeypatch.setenv(key, value)


def test_local_configuration(local_env):
    config = StorageConfig.from_env()

    assert config.is_local
    assert config.bucket == "nexuslake-test"
    assert config.endpoint == "http://localhost:9100"
    assert config.region == "us-east-1"


def test_default_backend(local_env, monkeypatch):
    monkeypatch.delenv("STORAGE_BACKEND")

    assert StorageConfig.from_env().is_local


def test_empty_bucket(local_env, monkeypatch):
    monkeypatch.setenv("S3_BUCKET", " ")

    with pytest.raises(ValueError, match="S3_BUCKET"):
        StorageConfig.from_env()


def test_unsupported_backend(local_env, monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "invalid")

    with pytest.raises(ValueError, match="Unsupported"):
        StorageConfig.from_env()


def test_remote_local_endpoint(local_env, monkeypatch):
    monkeypatch.setenv(
        "S3_ENDPOINT_URL",
        "https://s3.amazonaws.com",
    )

    with pytest.raises(ValueError, match="loopback"):
        StorageConfig.from_env()


def test_invalid_endpoint_scheme(local_env, monkeypatch):
    monkeypatch.setenv(
        "S3_ENDPOINT_URL",
        "ftp://localhost:9100",
    )

    with pytest.raises(ValueError, match="Invalid storage"):
        StorageConfig.from_env()


def test_aws_disabled(local_env, monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "aws")

    with patch("src.storage.s3_client.boto3.client") as client:
        with pytest.raises(RuntimeError, match="disabled"):
            S3Storage()

        client.assert_not_called()


def test_aws_configuration(local_env, monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "aws")
    monkeypatch.setenv("ALLOW_AWS_STORAGE", "true")

    config = StorageConfig.from_env()

    assert not config.is_local
    assert config.endpoint is None
    assert config.access_key is None
    assert config.secret_key is None


def test_local_client_configuration(local_env):
    with patch("src.storage.s3_client.boto3.client") as client:
        S3Storage()

        options = client.call_args.kwargs

        assert options["endpoint_url"] == "http://localhost:9100"
        assert options["config"].s3["addressing_style"] == "path"


def test_aws_client_configuration(local_env, monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "aws")
    monkeypatch.setenv("ALLOW_AWS_STORAGE", "true")

    with patch("src.storage.s3_client.boto3.client") as client:
        S3Storage()

        options = client.call_args.kwargs

        assert "endpoint_url" not in options
        assert "aws_access_key_id" not in options
        assert "aws_secret_access_key" not in options
        assert options["config"].s3["addressing_style"] == "virtual"


def test_aws_bucket_is_not_created(local_env, monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "aws")
    monkeypatch.setenv("ALLOW_AWS_STORAGE", "true")

    with patch("src.storage.s3_client.boto3.client") as client:
        storage = S3Storage()
        storage.ensure_bucket()

        client.return_value.head_bucket.assert_called_once_with(Bucket="nexuslake-test")

        client.return_value.create_bucket.assert_not_called()
