import pytest
import tempfile
import os
from unittest.mock import Mock, patch, MagicMock
from botocore.exceptions import ClientError
from src.s3_uploader import S3Uploader


class TestS3Uploader:
    @patch("boto3.client")
    def test_init(self, mock_boto_client):
        """Test S3Uploader initialization"""
        mock_s3 = MagicMock()
        mock_boto_client.return_value = mock_s3

        uploader = S3Uploader(
            endpoint="http://localhost:9000",
            access_key="test_key",
            secret_key="test_secret",
            bucket="test_bucket",
            region="us-east-1",
        )

        assert uploader.bucket == "test_bucket"
        mock_boto_client.assert_called_once_with(
            "s3",
            endpoint_url="http://localhost:9000",
            aws_access_key_id="test_key",
            aws_secret_access_key="test_secret",
            region_name="us-east-1",
        )

    @patch("boto3.client")
    def test_upload_file(self, mock_boto_client):
        """Test uploading file to S3"""
        mock_s3 = MagicMock()
        mock_boto_client.return_value = mock_s3

        uploader = S3Uploader(
            endpoint="http://localhost:9000",
            access_key="test_key",
            secret_key="test_secret",
            bucket="test_bucket",
        )

        # Create temporary file
        with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
            tmp_file.write(b"test content")
            tmp_path = tmp_file.name

        try:
            partition_fields = {
                "date": "2024-01-15",
                "market": "sol-updown-15m",
                "hour": "14",
            }

            s3_key = uploader.upload_file(tmp_path, partition_fields)

            # Check that S3 key matches the expected pattern
            assert s3_key.startswith("date=2024-01-15/market=sol-updown-15m/hour=14/")
            assert s3_key.endswith(os.path.basename(tmp_path))
            # Verify upload was called with correct arguments
            mock_s3.upload_file.assert_called_once()
            call_args = mock_s3.upload_file.call_args
            assert call_args[0][0] == tmp_path
            assert call_args[0][1] == "test_bucket"
            assert call_args[0][2] == s3_key
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    @patch("boto3.client")
    def test_upload_file_error(self, mock_boto_client):
        """Test handling upload errors"""
        mock_s3 = MagicMock()
        mock_s3.upload_file.side_effect = ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Access denied"}},
            "PutObject",
        )
        mock_boto_client.return_value = mock_s3

        uploader = S3Uploader(
            endpoint="http://localhost:9000",
            access_key="test_key",
            secret_key="test_secret",
            bucket="test_bucket",
        )

        with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
            tmp_path = tmp_file.name

        try:
            partition_fields = {
                "date": "2024-01-15",
                "market": "test-market",
                "hour": "14",
            }

            with pytest.raises(Exception, match="Failed to upload file to S3"):
                uploader.upload_file(tmp_path, partition_fields)
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    @patch("boto3.client")
    def test_ensure_bucket_exists_bucket_exists(self, mock_boto_client):
        """Test ensuring bucket exists when bucket already exists"""
        mock_s3 = MagicMock()
        mock_s3.head_bucket.return_value = True
        mock_boto_client.return_value = mock_s3

        uploader = S3Uploader(
            endpoint="http://localhost:9000",
            access_key="test_key",
            secret_key="test_secret",
            bucket="test_bucket",
        )

        uploader.ensure_bucket_exists()

        mock_s3.head_bucket.assert_called_once_with(Bucket="test_bucket")
        mock_s3.create_bucket.assert_not_called()

    @patch("boto3.client")
    def test_ensure_bucket_exists_create_bucket(self, mock_boto_client):
        """Test creating bucket when it doesn't exist"""
        mock_s3 = MagicMock()
        mock_s3.head_bucket.side_effect = ClientError(
            {"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket"
        )
        mock_boto_client.return_value = mock_s3

        uploader = S3Uploader(
            endpoint="http://localhost:9000",
            access_key="test_key",
            secret_key="test_secret",
            bucket="test_bucket",
        )

        uploader.ensure_bucket_exists()

        mock_s3.head_bucket.assert_called_once_with(Bucket="test_bucket")
        mock_s3.create_bucket.assert_called_once_with(Bucket="test_bucket")

    @patch("boto3.client")
    def test_ensure_bucket_exists_already_owned(self, mock_boto_client):
        """Test handling bucket already owned error"""
        mock_s3 = MagicMock()
        mock_s3.head_bucket.side_effect = ClientError(
            {"Error": {"Code": "404", "Message": "Not Found"}}, "HeadBucket"
        )
        mock_s3.create_bucket.side_effect = ClientError(
            {"Error": {"Code": "BucketAlreadyOwnedByYou", "Message": "Already owned"}},
            "CreateBucket",
        )
        mock_boto_client.return_value = mock_s3

        uploader = S3Uploader(
            endpoint="http://localhost:9000",
            access_key="test_key",
            secret_key="test_secret",
            bucket="test_bucket",
        )

        # Should not raise exception
        uploader.ensure_bucket_exists()
