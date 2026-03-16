"""
Template Loader - Loads evidence export templates
"""

from typing import List, Dict, Any
import os


class TemplateLoader:
    """Loads and manages evidence export templates"""
    
    def __init__(self):
        self.templates_dir = os.path.join(
            os.path.dirname(__file__),
            "templates",
        )
    
    async def list_templates(self) -> List[Dict[str, Any]]:
        """
        List available export templates.
        
        TODO: Implement template listing
        """
        # TODO: Implement template listing
        return []
    
    async def load_template(
        self,
        export_type: str,
        format: str,
    ) -> str:
        """
        Load template for export type and format.
        
        TODO: Implement template loading
        """
        # TODO: Implement template loading
        return ""

