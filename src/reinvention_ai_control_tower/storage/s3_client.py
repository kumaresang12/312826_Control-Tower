"""
S3 Client - Object storage operations
"""

from typing import Optional
import asyncio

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
        # Run synchronous boto3 operation in thread pool
        url = await asyncio.to_thread(
            self.s3_client.generate_presigned_url,
            "get_object",
            Params={"Bucket": bucket, "Key": key},
            ExpiresIn=expiration,
        )
        return url
    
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


