from fastapi import FastAPI, Depends
from jwt_keycloak import (
    validate_keycloak_token,
    require_roles,
    require_scopes,
    require_tenant,
    TokenData,
)

app = FastAPI()


# ---- Basic validation only ----
@app.get("/secure")
def secure(token: TokenData = Depends(validate_keycloak_token)):
    return {
        "user": token.sub,
        "tenant": token.tenant_id,
        "roles": token.realm_roles + token.client_roles,
        "scopes": token.scope,
    }


# ---- Role protected ----
@app.get("/admin")
def admin_area(
    token: TokenData = Depends(require_roles(["admin"]))
):
    return {"message": "Welcome Admin"}


# ---- Scope protected ----
@app.get("/reports")
def reports(
    token: TokenData = Depends(require_scopes(["reports:read"]))
):
    return {"message": "Reports access granted"}


# ---- Tenant isolation ----
@app.get("/tenant-data")
def tenant_data(
    token: TokenData = Depends(require_tenant("tenant_1"))
):
    return {"message": "Tenant specific data"}
