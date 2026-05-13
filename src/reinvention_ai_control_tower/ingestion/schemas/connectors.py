"""
Payload schemas for connectors module events (connectors.*).
"""
from __future__ import annotations

from typing import Optional

from .base import BasePayload


class ConnectorsConnectorInvoked(BasePayload):
    """connectors.connector.invoked"""
    connector_name: str
    operation: Optional[str] = None
    auth_method: Optional[str] = None


class ConnectorsConnectorCompleted(BasePayload):
    """connectors.connector.completed"""
    connector_name: str
    operation: Optional[str] = None
    latency_ms: Optional[int] = None
    byte_count: Optional[int] = None


class ConnectorsConnectorFailed(BasePayload):
    """connectors.connector.failed"""
    connector_name: str
    operation: Optional[str] = None
    error_code: Optional[str] = None
    error_message: Optional[str] = None


class ConnectorsSyncStarted(BasePayload):
    """connectors.sync.started"""
    connector_name: str
    sync_type: Optional[str] = None


class ConnectorsSyncCompleted(BasePayload):
    """connectors.sync.completed"""
    connector_name: str
    items_synced: Optional[int] = None
    latency_ms: Optional[int] = None
    byte_count: Optional[int] = None


class ConnectorsSyncFailed(BasePayload):
    """connectors.sync.failed"""
    connector_name: str
    error_code: Optional[str] = None
    error_message: Optional[str] = None
