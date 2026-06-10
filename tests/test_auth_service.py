import pytest
from fastapi import HTTPException

from reinvention_ai_control_tower.services import auth_service


@pytest.mark.asyncio
async def test_get_current_user_returns_dev_user_without_credentials_in_dev_mode(monkeypatch):
    monkeypatch.setattr(auth_service.settings, "AUTH_DEV_MODE", True)
    monkeypatch.setattr(auth_service.settings, "APP_ENV", "dev")

    result = await auth_service.get_current_user(credentials=None)

    assert result == auth_service._DEV_USER


@pytest.mark.asyncio
async def test_get_current_tenant_returns_dev_tenant_without_credentials_in_dev_mode(monkeypatch):
    monkeypatch.setattr(auth_service.settings, "AUTH_DEV_MODE", True)
    monkeypatch.setattr(auth_service.settings, "APP_ENV", "local")

    result = await auth_service.get_current_tenant(credentials=None)

    assert result == auth_service._DEV_USER["tenant_id"]


@pytest.mark.asyncio
async def test_get_current_user_returns_dev_user_for_non_prod_env_suffix(monkeypatch):
    monkeypatch.setattr(auth_service.settings, "AUTH_DEV_MODE", True)
    monkeypatch.setattr(auth_service.settings, "APP_ENV", "dev-eu")

    result = await auth_service.get_current_user(credentials=None)

    assert result == auth_service._DEV_USER


@pytest.mark.asyncio
async def test_get_current_user_requires_credentials_outside_dev_mode(monkeypatch):
    monkeypatch.setattr(auth_service.settings, "AUTH_DEV_MODE", False)
    monkeypatch.setattr(auth_service.settings, "APP_ENV", "dev")

    with pytest.raises(HTTPException) as exc_info:
        await auth_service.get_current_user(credentials=None)

    assert exc_info.value.status_code == 403
    assert exc_info.value.detail == "Not authenticated"