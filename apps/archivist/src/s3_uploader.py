import os
from typing import Dict
import boto3
from botocore.client import BaseClient
from botocore.exceptions import ClientError


class S3Uploader:
    def __init__(
        self,
        endpoint: str,
        access_key: str,
        secret_key: str,
        bucket: str,
        region: str = "us-east-1",
    ):
        self.bucket = bucket
        self.s3_client: BaseClient = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
        )

    def upload_file(
        self, local_path: str, partition_fields: Dict[str, str]
    ) -> str:
        """Upload Parquet file to S3/MinIO with partitioned path structure"""
        # Build S3 key: date=YYYY-MM-DD/market=.../hour=HH/filename.parquet
        date = partition_fields["date"]
        market = partition_fields["market"]
        hour = partition_fields["hour"]
        filename = os.path.basename(local_path)

        s3_key = f"date={date}/market={market}/hour={hour}/{filename}"

        try:
            self.s3_client.upload_file(local_path, self.bucket, s3_key)
            return s3_key
        except ClientError as e:
            raise Exception(f"Failed to upload file to S3: {e}")

    def ensure_bucket_exists(self):
        """Ensure the bucket exists, create if it doesn't"""
        try:
            self.s3_client.head_bucket(Bucket=self.bucket)
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code == "404" or error_code == "NoSuchBucket":
                # Bucket doesn't exist, create it
                try:
                    self.s3_client.create_bucket(Bucket=self.bucket)
                except ClientError as create_error:
                    create_error_code = create_error.response.get("Error", {}).get("Code", "")
                    # Bucket might have been created by another process
                    if create_error_code != "BucketAlreadyOwnedByYou":
                        raise Exception(f"Failed to create bucket: {create_error}")
            else:
                # Other error (permissions, etc.)
                raise Exception(f"Failed to check bucket existence: {e}")
