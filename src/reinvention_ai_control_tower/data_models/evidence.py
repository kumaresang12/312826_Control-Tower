"""
Evidence Data Models (Pydantic)
"""

from datetime import datetime
from typing import List, Optional, Dict, Any
from enum import Enum
from pydantic import BaseModel, Field


class ExportType(str, Enum):
    """Evidence export types"""
    AUDIT_TIMELINE = "AUDIT_TIMELINE"
    RESIDENCY_REPORT = "RESIDENCY_REPORT"
    ACCESS_CHANGES = "ACCESS_CHANGES"
    INSTALL_ACTIVE = "INSTALL_ACTIVE"
    INCIDENT_BUNDLE = "INCIDENT_BUNDLE"  # GA
    COMPLIANCE_PACK = "COMPLIANCE_PACK"  # GA


class ExportStatus(str, Enum):
    """Export status"""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


class TimeWindow(BaseModel):
    """Time window for export"""
    start: datetime
    end: datetime


class ExportFormat(str, Enum):
    """Supported export formats"""
    JSON = "json"
    CSV = "csv"
    PDF = "pdf"


class EvidenceExportRequest(BaseModel):
    """Evidence export request"""
    export_type: ExportType
    time_window: TimeWindow
    filters: Optional[Dict[str, Any]] = None
    # Requested output formats (defaults to JSON only)
    formats: Optional[List[ExportFormat]] = Field(
        default=[ExportFormat.JSON],
        description="Output formats to generate: json, csv, pdf",
    )
    purpose: Optional[str] = Field(None, max_length=500)


class EvidenceExportStatusResponse(BaseModel):
    """Evidence export status response"""
    export_id: str
    export_type: str
    status: ExportStatus
    created_at: datetime
    progress: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    available_formats: List[str] = Field(default_factory=list)


class EvidenceExportResultResponse(BaseModel):
    """Evidence export result response"""
    export_id: str
    export_type: str
    status: ExportStatus
    created_at: datetime
    completed_at: datetime
    metadata: Dict[str, Any]
    summary: Dict[str, Any]
    files: List[Dict[str, Any]]
    signature: Optional[Dict[str, Any]] = None  # GA


class EvidenceExportListResponse(BaseModel):
    """Evidence export list response"""
    exports: List[Dict[str, Any]]
    total: int


class EvidenceDownloadResponse(BaseModel):
    """Evidence download response"""
    download_url: str
    expires_at: datetime
    format: str
    size_bytes: int
    checksum_sha256: str


class VerificationRequest(BaseModel):
    """Evidence verification request"""
    export_id: str
    checksum_sha256: Optional[str] = None


class VerificationResultResponse(BaseModel):
    """Verification result response"""
    export_id: str
    verified: bool
    verification_time: datetime
    checks: List[Dict[str, Any]]
    certificate: Optional[Dict[str, Any]] = None


class ExportTemplateListResponse(BaseModel):
    """Export template list response"""
    templates: List[Dict[str, Any]]

