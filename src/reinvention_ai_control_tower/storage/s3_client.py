"""
S3 Client - Object storage operations
"""

import logging
from typing import Optional, Callable, Awaitable
import asyncio

logger = logging.getLogger(__name__)

try:
    import boto3
    from botocore.exceptions import ClientError
except ImportError:
    # boto3 not installed - will raise error on usage
    boto3 = None
    ClientError = Exception

from reinvention_ai_control_tower.config import settings


class S3Client:
    """Client for S3 operations"""
    
    def __init__(self):
        if boto3 is None:
            raise ImportError(
                "boto3 is not installed. Install it with: pip install boto3"
            )
        
        # Initialize boto3 S3 client
        # Note: boto3 is synchronous; we use asyncio.to_thread for async operations
        client_config = {
            "service_name": "s3",
            "region_name": settings.AWS_REGION,
        }
        
        if hasattr(settings, "S3_ENDPOINT_URL") and settings.S3_ENDPOINT_URL:
            client_config["endpoint_url"] = settings.S3_ENDPOINT_URL

        # Only add credentials if provided (otherwise use IAM role/default credentials)
        if settings.AWS_ACCESS_KEY_ID and settings.AWS_SECRET_ACCESS_KEY:
            client_config["aws_access_key_id"] = settings.AWS_ACCESS_KEY_ID
            client_config["aws_secret_access_key"] = settings.AWS_SECRET_ACCESS_KEY

        self.s3_client = boto3.client(**client_config)

        # Separate client for presigned URL generation — uses public endpoint so
        # the signature is computed against the externally accessible host.
        public_url = getattr(settings, "S3_PUBLIC_URL", "") or settings.S3_ENDPOINT_URL
        presign_config = {**client_config, "endpoint_url": public_url}
        self.presign_client = boto3.client(**presign_config)
    
    async def upload_object(
        self,
        bucket: str,
        key: str,
        data: bytes | str,
    ) -> str:
        """
        Upload object to S3.
        
        TODO: Implement S3 upload using asyncio.to_thread for async execution
        """
        # Convert string to bytes if needed
        if isinstance(data, str):
            data = data.encode("utf-8")
        
        # Run synchronous boto3 operation in thread pool
        await asyncio.to_thread(
            self.s3_client.put_object,
            Bucket=bucket,
            Key=key,
            Body=data,
        )
        
        return f"s3://{bucket}/{key}"

    # S3 / MinIO hard constraint: every part except the last must be >= 5 MB.
    _MIN_PART_BYTES: int = 5 * 1024 * 1024  # 5 MB

    async def upload_object_multipart(
        self,
        bucket: str,
        key: str,
        data: bytes | str,
        part_size_bytes: int = 5 * 1024 * 1024,
        progress_callback: Optional[
            Callable[[int, int], Awaitable[None] | None]
        ] = None,
    ) -> str:
        """Upload object using S3 multipart upload (MinIO compatible).

        MinIO / S3 rule: each non-final part must be >= 5 MB.  Content smaller
        than that minimum is automatically uploaded via a single put_object call.
        """
        if isinstance(data, str):
            data = data.encode("utf-8")

        # Silently clamp part_size to the S3/MinIO minimum so callers with a
        # custom part_size cannot accidentally trigger EntityTooSmall.
        part_size_bytes = max(part_size_bytes, self._MIN_PART_BYTES)

        total_size = len(data)
        total_parts = max(1, (total_size + part_size_bytes - 1) // part_size_bytes)

        # Content smaller than the minimum part size must use a single upload.
        if total_size < self._MIN_PART_BYTES or total_parts == 1:
            logger.info(
                "[S3] upload path=single key=%s/%s size=%d bytes (below part threshold)",
                bucket, key, total_size,
            )
            await self.upload_object(bucket=bucket, key=key, data=data)
            if progress_callback is not None:
                result = progress_callback(1, 1)
                if asyncio.iscoroutine(result):
                    await result
            return f"s3://{bucket}/{key}"

        upload = await asyncio.to_thread(
            self.s3_client.create_multipart_upload,
            Bucket=bucket,
            Key=key,
        )
        upload_id = upload["UploadId"]
        logger.info(
            "[S3] multipart upload started upload_id=%s key=%s/%s total_parts=%d total_bytes=%d",
            upload_id, bucket, key, total_parts, total_size,
        )
        uploaded_parts: list[dict[str, int | str]] = []

        try:
            for idx in range(total_parts):
                start = idx * part_size_bytes
                end = min(start + part_size_bytes, total_size)
                chunk = data[start:end]

                response = await asyncio.to_thread(
                    self.s3_client.upload_part,
                    Bucket=bucket,
                    Key=key,
                    PartNumber=idx + 1,
                    UploadId=upload_id,
                    Body=chunk,
                )
                uploaded_parts.append(
                    {
                        "ETag": response["ETag"],
                        "PartNumber": idx + 1,
                    }
                )
                logger.info(
                    "[S3] part uploaded part=%d/%d etag=%s key=%s/%s",
                    idx + 1, total_parts, response["ETag"], bucket, key,
                )

                if progress_callback is not None:
                    result = progress_callback(idx + 1, total_parts)
                    if asyncio.iscoroutine(result):
                        await result

            await asyncio.to_thread(
                self.s3_client.complete_multipart_upload,
                Bucket=bucket,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": uploaded_parts},
            )
            logger.info(
                "[S3] multipart upload completed upload_id=%s key=%s/%s parts=%d",
                upload_id, bucket, key, total_parts,
            )
        except Exception:
            logger.exception(
                "[S3] multipart upload failed, aborting upload_id=%s key=%s/%s",
                upload_id, bucket, key,
            )
            await asyncio.to_thread(
                self.s3_client.abort_multipart_upload,
                Bucket=bucket,
                Key=key,
                UploadId=upload_id,
            )
            raise

        return f"s3://{bucket}/{key}"
    
    async def generate_presigned_url(
        self,
        bucket: str,
        key: str,
        expiration: int = 3600,  # 1 hour
    ) -> str:
        """
        Generate pre-signed URL for object download.
        
        TODO: Implement pre-signed URL generation using asyncio.to_thread
        """
        # Use presign_client (configured with public endpoint) so the signature
        # is valid against the externally accessible MinIO host.
        url = await asyncio.to_thread(
            self.presign_client.generate_presigned_url,
            "get_object",
            Params={"Bucket": bucket, "Key": key},
            ExpiresIn=expiration,
        )
        return url

    # Generated by GitHub Copilot
    async def object_exists(
        self,
        bucket: str,
        key: str,
    ) -> bool:
        """Check whether an object exists in S3/MinIO."""
        try:
            await asyncio.to_thread(
                self.s3_client.head_object,
                Bucket=bucket,
                Key=key,
            )
            return True
        except ClientError as e:
            code = str(e.response.get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchKey", "NotFound"}:
                return False
            raise
    
    async def get_object(
        self,
        bucket: str,
        key: str,
    ) -> Optional[bytes]:
        """
        Get object from S3.
        
        TODO: Implement S3 get using asyncio.to_thread
        """
        try:
            # Run synchronous boto3 operation in thread pool
            response = await asyncio.to_thread(
                self.s3_client.get_object,
                Bucket=bucket,
                Key=key,
            )
            return response["Body"].read()
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchKey":  # type: ignore
                return None
            raise
    
    async def delete_object(
        self,
        bucket: str,
        key: str,
    ) -> None:
        """
        Delete object from S3.
        
        TODO: Implement S3 delete using asyncio.to_thread
        """
        # Run synchronous boto3 operation in thread pool
        await asyncio.to_thread(
            self.s3_client.delete_object,
            Bucket=bucket,
            Key=key,
        )

    async def ensure_buckets_exist(self, buckets: list[str]) -> None:
        """
        Ensure that the specified buckets exist, creating them if necessary.
        Idempotent operation suitable for application startup.
        """
        for bucket in buckets:
            try:
                # head_bucket is a lightweight check
                await asyncio.to_thread(self.s3_client.head_bucket, Bucket=bucket)
            except ClientError:
                try:
                    # Bucket doesn't exist, try to create it
                    await asyncio.to_thread(self.s3_client.create_bucket, Bucket=bucket)
                except Exception:
                    # Swallow creation errors (might lack permissions in managed env)
                    pass


