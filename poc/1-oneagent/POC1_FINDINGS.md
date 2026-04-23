# POC 1 — Dynatrace OneAgent

## Objective
Evaluate OneAgent for monitoring the Control Tower Python/FastAPI application running in Docker on WSL2.

---

## Approaches Tried

### Approach 1 — Sidecar Container
Run `dynatrace/oneagent` as a privileged sidecar container alongside existing services.

**How it works:**
- OneAgent container shares host PID namespace (`pid: host`)
- Mounts `/proc`, `/sys`, `/` to read system metrics
- Mounts Docker socket to discover containers

**Result:**
| Feature | Status |
|---|---|
| Host metrics (CPU, memory) | ✅ Working |
| Container detection | ✅ Working |
| Kafka JVM monitoring | ✅ Working |
| Logs | ✅ Working |
| Python deep traces | ❌ Not applicable — container isolation |

---

### Approach 2 — Code Module Injection (Application-Only)
Bake OneAgent Python code module into the application Docker image via Dockerfile.

**How it works:**
```dockerfile
COPY --from=nrh57182.live.dynatrace.com/linux/oneagent-codemodules:python / /
ENV LD_PRELOAD=/opt/dynatrace/oneagent/agent/lib64/liboneagentproc.so
```
App containers connect to Dynatrace via `DT_TENANT`, `DT_TENANTTOKEN`, `DT_CONNECTION_POINT`.

**Result:**
| Feature | Status |
|---|---|
| Host metrics | ❌ Not available (application-only mode) |
| Python deep traces | ❌ "Restart required" / inconsistent host identifier |
| Process detection | ✅ Seen in Dynatrace |
| Process metrics (CPU, memory) | ✅ Working |

---

### Approach 3 — Both Together
Run sidecar (host monitoring) + code modules (Python traces) simultaneously.

**Result:** Inconsistent host identifier conflict — Dynatrace raised availability alerts.

---

## Key Learnings

1. **OneAgent works best on bare metal/VMs** — not Docker-on-WSL2
2. **Python deep monitoring** requires process injection which WSL2 + Docker prevents (`Not applicable`)
3. **Sidecar approach** gives infrastructure monitoring but not Python traces
4. **Code module approach** is "application-only" — no host-level monitoring
5. **Alpine Linux** not supported for Python code modules — `python:3.13-slim` (Debian) is correct
6. **No ActiveGate needed** for SaaS direct communication
7. **PaaS token** (`InstallerDownload` scope) used for OneAgent download — separate from API token

---

## Files Created

```
poc/1-oneagent/
├── Dockerfile.oneagent          # Code module injection Dockerfile
├── docker-compose.oneagent.yml  # Override file for OneAgent services
├── .env                         # Dynatrace credentials (gitignored)
├── .env.example                 # Credentials template
└── POC1_FINDINGS.md             # This file
```

## Run Commands

```bash
# Build base image
docker-compose build

# Build OneAgent image
docker build -f poc/1-oneagent/Dockerfile.oneagent -t reinvention/control-tower:oneagent .

# Start with OneAgent
docker-compose -f docker-compose.yml -f poc/1-oneagent/docker-compose.oneagent.yml --env-file poc/1-oneagent/.env up -d
```

---

## Conclusion

**OneAgent is not suitable for Python deep traces in Docker-on-WSL2.**
Infrastructure monitoring works but Python application traces are blocked by container isolation.

**Recommended next step:** POC 2 — Dynatrace OTel Collector, which sends traces via HTTP (no process injection required).
