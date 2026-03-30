import pytest
from fastapi import HTTPException, status

from reinvention_ai_control_tower.api_endpoints.admin import admin as admin_api


@pytest.fixture
def allow_permissions(monkeypatch):
    monkeypatch.setattr(admin_api, "require_permission", lambda *args, **kwargs: None)


@pytest.mark.asyncio
async def test_get_tenant_posture_success(monkeypatch, allow_permissions):
    expected = {"tenant_id": "t1", "status": "ok"}

    class FakePostureService:
        async def get_tenant_posture(self, tenant_id, include_deprecated):
            assert tenant_id == "t1"
            assert include_deprecated is True
            return expected

    monkeypatch.setattr(admin_api, "PostureService", FakePostureService)

    result = await admin_api.get_tenant_posture(
        tenant_id="t1",
        include_deprecated=True,
        current_user={"tenant_id": "t1"},
    )
    assert result == expected


@pytest.mark.asyncio
async def test_get_tenant_posture_404_when_missing(monkeypatch, allow_permissions):
    class FakePostureService:
        async def get_tenant_posture(self, tenant_id, include_deprecated):
            return None

    monkeypatch.setattr(admin_api, "PostureService", FakePostureService)

    with pytest.raises(HTTPException) as exc:
        await admin_api.get_tenant_posture(
            tenant_id="t1",
            include_deprecated=False,
            current_user={"tenant_id": "t1"},
        )
    assert exc.value.status_code == status.HTTP_404_NOT_FOUND


@pytest.mark.asyncio
async def test_disable_connector_calls_service(monkeypatch, allow_permissions):
    class FakeControlService:
        async def disable_connector(self, tenant_id, request, requester):
            assert tenant_id == "t1"
            assert requester["tenant_id"] == "t1"
            return {"status": "queued"}

    monkeypatch.setattr(admin_api, "ControlService", FakeControlService)

    result = await admin_api.disable_connector(
        tenant_id="t1",
        request={"connector_id": "conn-1", "reason": "test"},
        current_user={"tenant_id": "t1"},
    )
    assert result["status"] == "queued"


@pytest.mark.asyncio
async def test_get_tenant_budgets_404_when_missing(monkeypatch, allow_permissions):
    class FakeBudgetService:
        async def get_tenant_budgets(self, tenant_id):
            return None

    monkeypatch.setattr(admin_api, "BudgetService", FakeBudgetService)

    with pytest.raises(HTTPException) as exc:
        await admin_api.get_tenant_budgets(
            tenant_id="t1",
            current_user={"tenant_id": "t1"},
        )
    assert exc.value.status_code == status.HTTP_404_NOT_FOUND


@pytest.mark.asyncio
async def test_update_tenant_budgets_calls_service(monkeypatch, allow_permissions):
    class FakeBudgetService:
        async def update_tenant_budgets(self, tenant_id, request, requester):
            assert tenant_id == "t1"
            return {"tenant_id": tenant_id, "updated": True}

    monkeypatch.setattr(admin_api, "BudgetService", FakeBudgetService)

    result = await admin_api.update_tenant_budgets(
        tenant_id="t1",
        request={"monthly_budget_usd": 5000},
        current_user={"tenant_id": "t1"},
    )
    assert result["updated"] is True


@pytest.mark.asyncio
async def test_list_pending_approvals_calls_service(monkeypatch, allow_permissions):
    captured = {}

    class FakeApprovalService:
        async def list_approvals(self, user_id, status_filter, limit):
            captured["user_id"] = user_id
            captured["status_filter"] = status_filter
            captured["limit"] = limit
            return {"approvals": [], "total": 0}

    monkeypatch.setattr(admin_api, "ApprovalService", FakeApprovalService)

    result = await admin_api.list_pending_approvals(
        status_filter="pending",
        limit=10,
        current_user={"tenant_id": "t1", "user_id": "u1"},
    )

    assert result["total"] == 0
    assert captured == {
        "user_id": "u1",
        "status_filter": "pending",
        "limit": 10,
    }


@pytest.mark.asyncio
async def test_approve_and_deny_request_paths(monkeypatch, allow_permissions):
    class FakeApprovalService:
        async def approve_request(self, approval_id, request, approver):
            assert approver["tenant_id"] == "t1"
            return {"approval_id": approval_id, "status": "approved"}

        async def deny_request(self, approval_id, request, approver):
            assert approver["tenant_id"] == "t1"
            return {"approval_id": approval_id, "status": "denied"}

    monkeypatch.setattr(admin_api, "ApprovalService", FakeApprovalService)

    approved = await admin_api.approve_request(
        approval_id="a1",
        request={"comment": "ok"},
        current_user={"tenant_id": "t1"},
    )
    denied = await admin_api.deny_request(
        approval_id="a2",
        request={"comment": "no"},
        current_user={"tenant_id": "t1"},
    )

    assert approved["status"] == "approved"
    assert denied["status"] == "denied"


@pytest.mark.asyncio
async def test_list_actions_calls_control_service(monkeypatch, allow_permissions):
    captured = {}

    class FakeControlService:
        async def list_actions(self, **kwargs):
            captured.update(kwargs)
            return {"actions": [], "total": 0}

    monkeypatch.setattr(admin_api, "ControlService", FakeControlService)

    result = await admin_api.list_actions(
        tenant_id="t1",
        action_type="disable_tool",
        status_filter="completed",
        start_time="2026-01-01T00:00:00Z",
        end_time="2026-01-02T00:00:00Z",
        limit=25,
        current_user={"tenant_id": "t1"},
    )
    assert result["total"] == 0
    assert captured["tenant_id"] == "t1"
    assert captured["limit"] == 25