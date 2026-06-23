"""
Event Normalizer - Transform to normalized Ops Event Model
"""

from typing import Dict, Any
from reinvention_ai_control_tower.ingestion.processors.hub_processor import HubProcessor
from reinvention_ai_control_tower.ingestion.processors.tools_processor import ToolsProcessor
from reinvention_ai_control_tower.ingestion.processors.connectors_processor import ConnectorsProcessor
from reinvention_ai_control_tower.ingestion.processors.memory_processor import MemoryProcessor
from reinvention_ai_control_tower.ingestion.processors.canvas_processor import CanvasProcessor
from reinvention_ai_control_tower.ingestion.processors.marketplace_processor import MarketplaceProcessor
from reinvention_ai_control_tower.ingestion.processors.litellm_processor import LiteLLMProcessor


class EventNormalizer:
    """Normalizes events to unified Ops Event Model"""

    def __init__(self):
        self.hub_processor = HubProcessor()
        self.tools_processor = ToolsProcessor()
        self.connectors_processor = ConnectorsProcessor()
        self.memory_processor = MemoryProcessor()
        self.canvas_processor = CanvasProcessor()
        self.marketplace_processor = MarketplaceProcessor()
        self.litellm_processor = LiteLLMProcessor()
    
    async def normalize(
        self,
        event: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Normalize event to unified Ops Event Model.
        Routes the event to the appropriate product-specific processor.
        """
        event_type = event.get("event_type", "")
        event_category = event_type.split(".")[0] if "." in event_type else ""
        
        # Route to appropriate processor
        if event_category == "hub":
            return await self.hub_processor.normalize(event)
        elif event_category == "tools":
            return await self.tools_processor.normalize(event)
        elif event_category == "connectors":
            return await self.connectors_processor.normalize(event)
        elif event_category == "memory":
            return await self.memory_processor.normalize(event)
        elif event_category == "canvas":
            return await self.canvas_processor.normalize(event)
        elif event_category == "marketplace":
            return await self.marketplace_processor.normalize(event)
        elif event_category == "litellm":
            return await self.litellm_processor.normalize(event)
        else:
            raise ValueError(f"Unknown event category: {event_category}")

