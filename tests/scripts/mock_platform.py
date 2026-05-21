import uvicorn
from fastapi import FastAPI, Request
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("mock-platform")

app = FastAPI(title="Mock AI Platform")

@app.middleware("http")
async def log_requests(request: Request, call_next):
    logger.info(f"Received request: {request.method} {request.url.path}")
    body = await request.body()
    if body:
        logger.info(f"Body: {body.decode()}")
    response = await call_next(request)
    return response

# --- Hub Mocks ---
@app.post("/hub/tenants/{tenant_id}/workflows/pause")
async def pause_workflows(tenant_id: str):
    logger.info(f"HUB: Pausing workflows for tenant {tenant_id}")
    return {"status": "paused", "count": 5}

# --- Tools Mocks ---
@app.post("/tools/tenants/{tenant_id}/exports/deny")
async def deny_export(tenant_id: str):
    logger.info(f"TOOLS: Denying export for tenant {tenant_id}")
    return {"status": "denied"}

# --- Connectors Mocks ---
@app.post("/connectors/tenants/{tenant_id}/connectors/{connector_id}/disable")
async def disable_connector(tenant_id: str, connector_id: str):
    logger.info(f"CONNECTORS: Disabling connector {connector_id} for tenant {tenant_id}")
    return {"status": "disabled"}


# --- Canvas Mocks ---
@app.post("/canvas/tenants/{tenant_id}/projects/{project_id}/archive")
async def archive_project(tenant_id: str, project_id: str):
    logger.info(f"CANVAS: Archiving project {project_id} for tenant {tenant_id}")
    return {"status": "archived"}


# --- Marketplace Mocks ---
@app.post("/marketplace/tenants/{tenant_id}/assets/{asset_id}/block")
async def block_asset(tenant_id: str, asset_id: str):
    logger.info(f"MARKETPLACE: Blocking asset {asset_id} for tenant {tenant_id}")
    return {"status": "blocked"}

@app.get("/health")
def health():
    return {"status": "mock-running"}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080)
