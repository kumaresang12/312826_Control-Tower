"""
Payload schemas for marketplace module events (marketplace.*).
"""
from __future__ import annotations

from typing import Optional

from .base import BasePayload


class MarketplaceAssetPublished(BasePayload):
    """marketplace.asset.published"""
    asset_name: str
    asset_type: str
    publisher_id: str
    version: Optional[str] = None


class MarketplaceAssetInstalled(BasePayload):
    """marketplace.asset.installed"""
    asset_name: str
    installed_by: str
    version: Optional[str] = None


class MarketplaceAssetUninstalled(BasePayload):
    """marketplace.asset.uninstalled"""
    asset_name: str
    uninstalled_by: str


class MarketplaceAssetUpdated(BasePayload):
    """marketplace.asset.updated"""
    asset_name: str
    asset_type: Optional[str] = None
    version: Optional[str] = None
    updated_by: Optional[str] = None


class MarketplaceAssetUnpublished(BasePayload):
    """marketplace.asset.unpublished"""
    asset_name: str
    unpublished_by: Optional[str] = None
    reason: Optional[str] = None
