import json
from datetime import UTC, datetime

from botocore.exceptions import ClientError

from src.storage.s3_client import S3Storage


class CheckpointManager:
    def __init__(self):
        self.storage = S3Storage()
        self.key = "checkpoints/orders_incremental.json"

    def load(self):

        try:
            response = self.storage.client.get_object(
                Bucket=self.storage.bucket, Key=self.key
            )

            try:
                return json.loads(response["Body"].read())
            finally:
                response["Body"].close()

        except ClientError as error:
            if error.response["Error"]["Code"] in ("NoSuchKey", "404", "NotFound"):
                return None

            raise

    def save(self, checkpoint):

        payload = {
            **checkpoint,
            "checkpoint_updated_at": datetime.now(UTC).isoformat(),
        }

        self.storage.client.put_object(
            Bucket=self.storage.bucket,
            Key=self.key,
            Body=json.dumps(payload, indent=2).encode(),
            ContentType="application/json",
        )

        assert self.load() == payload

        print("Checkpoint persisted and verified")

        return payload
