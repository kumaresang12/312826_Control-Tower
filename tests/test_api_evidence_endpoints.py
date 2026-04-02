import sys
import types

import pytest
from fastapi import HTTPException, status

from reinvention_ai_control_tower.api_endpoints.evidence import evidence as evidence_api


@pytest.fixture
def allow_permissions(monkeypatch):
    monkeypatch.setattr(evidence_api, "require_permission", lambda *args, **kwargs: None)


@pytest.mark.asyncio
async def test_create_evidence_export_success(monkeypatch, allow_permissions):
    expected = {"export_id": "exp-1", "status": "pending"}

    class FakeService:
        async def create_export(self, request, requester):
            assert requester["tenant_id"] == "tenant-1"
            return expected

    monkeypatch.setattr(evidence_api, "EvidenceExportService", FakeService)

    result = await evidence_api.create_evidence_export(
        request={"export_type": "audit"},
        current_user={"tenant_id": "tenant-1", "roles": ["control_tower:viewer"]},
    )
    assert result == expected


@pytest.mark.asyncio
async def test_create_evidence_export_wraps_exception_to_500(monkeypatch, allow_permissions):
    class FakeService:
        async def create_export(self, request, requester):
            raise RuntimeError("boom")

    monkeypatch.setattr(evidence_api, "EvidenceExportService", FakeService)

    with pytest.raises(HTTPException) as exc:
        await evidence_api.create_evidence_export(
            request={"export_type": "audit"},
            current_user={"tenant_id": "tenant-1"},
        )
    assert exc.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    assert "boom" in str(exc.value.detail)


@pytest.mark.asyncio
async def test_get_export_status_404_when_missing(monkeypatch, allow_permissions):
    class FakeService:
        async def get_export_status(self, export_id, tenant_id):
            return None

    monkeypatch.setattr(evidence_api, "EvidenceExportService", FakeService)

    with pytest.raises(HTTPException) as exc:
        await evidence_api.get_export_status(
            export_id="missing",
            current_user={"tenant_id": "tenant-1"},
        )
    assert exc.value.status_code == status.HTTP_404_NOT_FOUND


@pytest.mark.asyncio
async def test_list_exports_passes_filters(monkeypatch, allow_permissions):
    called = {}

    class FakeService:
        async def list_exports(self, **kwargs):
            called.update(kwargs)
            return {"items": [], "total": 0}

    monkeypatch.setattr(evidence_api, "EvidenceExportService", FakeService)

    result = await evidence_api.list_exports(
        status_filter="pending",
        export_type="audit",
        start_time="2026-01-01T00:00:00Z",
        end_time="2026-01-02T00:00:00Z",
        limit=20,
        current_user={"tenant_id": "tenant-1"},
    )
    assert result == {"items": [], "total": 0}
    assert called["tenant_id"] == "tenant-1"
    assert called["status_filter"] == "pending"
    assert called["limit"] == 20


@pytest.mark.asyncio
async def test_download_export_404_when_not_ready(monkeypatch, allow_permissions):
    class FakeService:
        async def get_download_url(self, export_id, tenant_id, format):
            return None

    monkeypatch.setattr(evidence_api, "EvidenceExportService", FakeService)

    with pytest.raises(HTTPException) as exc:
        await evidence_api.download_export(
            export_id="exp-1",
            format="json",
            current_user={"tenant_id": "tenant-1"},
        )
    assert exc.value.status_code == status.HTTP_404_NOT_FOUND


@pytest.mark.asyncio
async def test_verify_evidence_success(monkeypatch):
    fake_mod = types.ModuleType("verification_service")

    class FakeVerificationService:
        async def verify_evidence(self, request, tenant_id):
            return {"valid": True, "checksum_match": True, "tenant_id": tenant_id}

    fake_mod.VerificationService = FakeVerificationService
    monkeypatch.setitem(
        sys.modules,
        "reinvention_ai_control_tower.evidence.verification.verification_service",
        fake_mod,
    )

    result = await evidence_api.verify_evidence(
        request={"export_id": "exp-1", "signature": "abc"},
        current_user={"tenant_id": "tenant-9"},
    )
    assert result["valid"] is True
    assert result["tenant_id"] == "tenant-9"


@pytest.mark.asyncio
async def test_list_export_templates_success(monkeypatch, allow_permissions):
    fake_mod = types.ModuleType("template_loader")

    class FakeTemplateLoader:
        async def list_templates(self):
            return [{"id": "default", "name": "Default"}]

    fake_mod.TemplateLoader = FakeTemplateLoader
    monkeypatch.setitem(
        sys.modules,
        "reinvention_ai_control_tower.evidence.templates.template_loader",
        fake_mod,
    )

    result = await evidence_api.list_export_templates(current_user={"tenant_id": "tenant-1"})
    assert hasattr(result, "templates")
    assert result.templates[0]["id"] == "default"