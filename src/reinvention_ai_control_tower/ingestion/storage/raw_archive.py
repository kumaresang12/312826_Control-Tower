"""
Raw Archive - S3 writer for raw events
"""

from typing import Dict, Any
import json
from reinvention_ai_control_tower.storage.s3_client import S3Client
from reinvention_ai_control_tower.config import settings


class RawArchive:
    """Archives raw events to S3"""
    
    def __init__(self):
        self.s3_client = S3Client()
    
    async def store(
        self,
        event: Dict[str, Any],
    ) -> str:
        """
        Store raw event in S3.
        
        TODO: Implement S3 storage:
        1. Serialize event to JSON
        2. Generate S3 key (tenant_id/region/date/event_id.json)
        3. Upload to S3
        4. Return S3 path
        """
        # TODO: Implement S3 storage
        event_id = event.get("event_id")
        tenant_id = event.get("tenant_id")
        region = event.get("region")
        event_time = event.get("event_time")
        
        # Generate S3 key
        s3_key = f"{tenant_id}/{region}/{event_time[:10]}/{event_id}.json"
        
        # Upload to S3
        await self.s3_client.upload_object(
            bucket=settings.S3_BUCKET,
            key=s3_key,
            data=json.dumps(event),
        )
        
        return s3_key

