# Slurp: AI Agent for the Harvard FASRC Slurm Cluster

## Context

Harvard FASRC operates the Cannon cluster — one of the largest academic HPC systems in the US. Researchers routinely over-provision Slurm jobs (requesting 128GB when they use 2GB, reserving 4 GPUs when they use 1) because the defaults are fear, habit, and copy-paste. Meanwhile, FASRC leadership lacks visibility into what programming languages and tools the cluster actually runs, making capacity planning and support decisions harder than they need to be.

Slurp is an AI-backed agent that lives inside the Slurm pipeline to:
1. **Right-size resources** — advise researchers on appropriate CPU, memory, GPU, and time allocations based on their own historical usage
2. **Gather language/tool telemetry** — detect what's running (Python, R, MATLAB, PyTorch, etc.) without inspecting code or data

A smaak taste package (`goose-group.slurp`) has been created with philosophy, constraints, behavior, and two skills (`assess-resources`, `detect-languages`).

---

## Architecture

### Components

```
┌─────────────────────────────────────────────────────────────────┐
│                        SLURM PIPELINE                           │
│                                                                 │
│  sbatch ──► job_submit ──► queue ──► Prolog ──► RUN ──► Epilog  │
│               │                       │                   │     │
│               ▼                       ▼                   ▼     │
│          slurp-advisor          slurp-monitor       slurp-collector
│          (Lua plugin)          (SPANK plugin)      (Epilog script)
│               │                       │                   │     │
└───────────────┼───────────────────────┼───────────────────┼─────┘
                │                       │                   │
                ▼                       ▼                   ▼
         ┌──────────────────────────────────────────────────────┐
         │                    slurp-brain                        │
         │              (Python FastAPI service)                 │
         │                                                      │
         │  ┌─────────────┐  ┌──────────────┐  ┌────────────┐  │
         │  │ Advisor API  │  │ Ingestion    │  │ Analytics  │  │
         │  │ (<10ms resp) │  │ Worker       │  │ Engine     │  │
         │  └──────┬───────┘  └──────┬───────┘  └─────┬──────┘  │
         │         │                 │                 │         │
         │         ▼                 ▼                 ▼         │
         │  ┌─────────────────────────────────────────────────┐  │
         │  │              Redis (cache + queue)               │  │
         │  └──────────────────────┬──────────────────────────┘  │
         │                         │                             │
         │  ┌──────────────────────▼──────────────────────────┐  │
         │  │           PostgreSQL (slurp-store)               │  │
         │  └─────────────────────────────────────────────────┘  │
         └──────────────────────────────────────────────────────┘
                                   │
                                   ▼
                            ┌─────────────┐
                            │  slurp-dash  │
                            │  (Web UI)    │
                            └─────────────┘
```

### 5 Components

| Component | What it does | Language | Runs where |
|-----------|-------------|----------|------------|
| **slurp-advisor** | Pre-submit: looks up cached recommendations for this user+job fingerprint, returns suggestion in <10ms | Lua (job_submit plugin) | slurmctld |
| **slurp-monitor** | During execution: snapshots process table + GPU utilization at intervals | C (SPANK plugin) | Compute nodes |
| **slurp-collector** | Post-job: gathers sacct data, module loads, process logs, writes to Redis queue | Bash (Epilog script) | Compute nodes + slurmctld |
| **slurp-brain** | Background service: ingests data, computes job fingerprints, generates recommendations, serves advisor API, runs AI inference for NL queries | Python (FastAPI) | Dedicated service node |
| **slurp-dash** | Web dashboard: cluster-wide stats for admins, personal usage for researchers | Python (FastAPI + HTMX) | Service node |
| **slurp-store** | PostgreSQL database + Redis cache | PostgreSQL + Redis | Service node |

---

## Slurm Integration Points

### 1. `job_submit.lua` (slurp-advisor)
**When:** At `sbatch` submission, before job enters queue
**What Slurp does:**
- Parse the job script: extract `#SBATCH` directives, module loads, executable commands
- Compute a job fingerprint: `{user}:{executable}:{modules_hash}:{structure}`
- Query Redis for a cached recommendation matching this fingerprint
- If found, inject recommendation as a job comment (visible via `scontrol show job`)
- If not found, tag job for first-time tracking
- **Never block or modify the job** — advisory only
- **Must complete in <100ms** — Redis lookup only, no DB queries, no inference

```lua
-- /etc/slurm/job_submit.lua (simplified)
function slurm_job_submit(job_desc, part_list, submit_uid)
    local fingerprint = compute_fingerprint(job_desc, submit_uid)
    local recommendation = redis_get("slurp:rec:" .. fingerprint)
    if recommendation then
        job_desc.comment = "SLURP: " .. recommendation
    end
    return slurm.SUCCESS  -- always succeed
end
```

### 2. SPANK plugin (slurp-monitor)
**When:** `task_init` and `task_exit` callbacks during job execution
**What Slurp does:**
- At `task_init`: record start time, snapshot `$LOADEDMODULES`, record `CUDA_VISIBLE_DEVICES`, capture `SINGULARITY_CONTAINER` / `APPTAINER_NAME` if set
- Periodically (configurable, default 60s): snapshot cgroup process list (`/proc/*/cmdline`), GPU utilization via `nvidia-smi --query-gpu`
- **Container-aware process capture**: when Singularity/Podman detected, walk past the runtime process to capture child processes (the actual workload). Container processes are visible from host via cgroup — this is the primary detection path for containerized jobs.
- At `task_exit`: write collected samples to `/tmp/slurp/${SLURM_JOB_ID}.json`
- **Fail open**: if any collection fails, silently skip

### 3. Epilog script (slurp-collector)
**When:** After job completes on each compute node
**What Slurp does:**
- Read `/tmp/slurp/${SLURM_JOB_ID}.json` (from SPANK monitor)
- Query `sacct -j ${SLURM_JOB_ID}` for: MaxRSS, TotalCPU, Elapsed, AllocCPUS, AllocTRES, ReqMem, Timelimit, ExitCode
- Detect languages/tools from: module loads, process names, environment variables
- Package everything into a JSON payload and push to Redis queue `slurp:ingest`
- Clean up temp files
- **Timeout: 30 seconds max** — if slurp-brain is unreachable, write to local spool directory for later pickup

### 4. EpilogSlurmctld (centralized post-job)
**When:** After all nodes finish Epilog, on the controller
**What Slurp does:**
- Trigger slurp-brain to process this job's data (HTTP POST to brain API)
- This is where the centralized recommendation update happens

---

## Data Model (PostgreSQL)

### Core Tables

```sql
-- Job history with resource usage
CREATE TABLE jobs (
    id              BIGSERIAL PRIMARY KEY,
    slurm_job_id    BIGINT NOT NULL UNIQUE,
    user_name       TEXT NOT NULL,
    group_name      TEXT,
    partition       TEXT,
    job_name        TEXT,
    fingerprint     TEXT NOT NULL,  -- computed job type signature

    -- Requested resources
    req_cpus        INT,
    req_mem_mb      BIGINT,
    req_gpus        INT,
    req_time_sec    BIGINT,

    -- Actual usage
    max_rss_mb      BIGINT,
    total_cpu_sec   BIGINT,
    elapsed_sec     BIGINT,
    avg_gpu_util    REAL,        -- 0-100%
    peak_gpu_mem_mb BIGINT,
    exit_code       INT,
    state           TEXT,        -- COMPLETED, FAILED, TIMEOUT, OOM

    -- Efficiency (computed)
    cpu_efficiency  REAL,        -- TotalCPU / (Elapsed * AllocCPUS)
    mem_efficiency  REAL,        -- MaxRSS / ReqMem
    time_efficiency REAL,        -- Elapsed / Timelimit
    gpu_efficiency  REAL,        -- avg utilization across allocated GPUs

    submitted_at    TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    INDEX idx_jobs_fingerprint (fingerprint),
    INDEX idx_jobs_user (user_name),
    INDEX idx_jobs_completed (completed_at)
);

-- Language/tool detection per job
CREATE TABLE job_tools (
    id                  BIGSERIAL PRIMARY KEY,
    job_id              BIGINT REFERENCES jobs(id),
    tool_name           TEXT NOT NULL,       -- "python", "pytorch", "mpi"
    category            TEXT NOT NULL,       -- "language", "framework", "parallel", "domain", "infrastructure"
    confidence          TEXT NOT NULL,       -- "high", "medium", "low", "containerized-unknown"
    evidence            TEXT[],              -- ["module:python/3.10", "process:python3", "image:pytorch.sif"]
    container_runtime   TEXT,                -- "singularity", "podman", NULL if bare metal
    container_image     TEXT,                -- "nvcr.io/nvidia/pytorch:24.01-py3", "custom.sif"

    INDEX idx_job_tools_name (tool_name),
    INDEX idx_job_tools_category (category),
    INDEX idx_job_tools_container (container_runtime)
);

-- Pre-computed recommendations (served from Redis, persisted here)
CREATE TABLE recommendations (
    id              BIGSERIAL PRIMARY KEY,
    fingerprint     TEXT NOT NULL,
    resource        TEXT NOT NULL,    -- "memory", "cpu", "gpu", "time"
    recommended     TEXT NOT NULL,    -- "32G", "4", "1", "4:00:00"
    evidence        JSONB NOT NULL,   -- {p50, p95, max, n_jobs, confidence}
    waste_score     REAL,             -- impact ranking
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE(fingerprint, resource)
);

-- User profiles: one per active researcher
CREATE TABLE user_profiles (
    id                  BIGSERIAL PRIMARY KEY,
    user_name           TEXT NOT NULL UNIQUE,
    cohort              TEXT,            -- PI group / Slurm account
    total_jobs          INT,
    primary_languages   JSONB,           -- [{"lang": "Python", "pct": 80}, ...]
    primary_partitions  JSONB,           -- [{"partition": "gpu", "pct": 60}, ...]
    resource_patterns   JSONB NOT NULL,  -- per-dimension: {typical_request, typical_usage, avg_efficiency, trend}
    efficiency_score    REAL,            -- composite 0-100 (GPU 40%, mem 30%, CPU 20%, time 10%)
    failure_rate        REAL,
    common_failures     JSONB,           -- ["TIMEOUT", "OOM"]
    window_days         INT DEFAULT 90,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    INDEX idx_user_profiles_cohort (cohort)
);

-- Workload profiles: one per job fingerprint
CREATE TABLE workload_profiles (
    id                  BIGSERIAL PRIMARY KEY,
    fingerprint         TEXT NOT NULL UNIQUE,
    canonical_name      TEXT,            -- human-readable label
    user_count          INT,
    job_count           INT,
    resource_envelope   JSONB NOT NULL,  -- per-dimension: {p50, p75, p95, max, variance, recommended}
    recommended_partition TEXT,
    confidence          TEXT,            -- "high", "medium", "low"
    stability           REAL,            -- coefficient of variation (< 0.3 stable, > 0.7 volatile)
    drift_detected      BOOLEAN DEFAULT FALSE,
    languages           JSONB,
    window_days         INT DEFAULT 90,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    INDEX idx_workload_profiles_confidence (confidence)
);

-- Cluster profiles: aggregate stats by partition + time period
CREATE TABLE cluster_profiles (
    id                      BIGSERIAL PRIMARY KEY,
    partition               TEXT NOT NULL,       -- partition name or "all"
    period                  TEXT NOT NULL,        -- "day", "week", "month"
    period_start            DATE NOT NULL,
    total_jobs              INT,
    total_cpu_hours         REAL,
    total_gpu_hours         REAL,
    wasted_cpu_hours        REAL,
    wasted_gpu_hours        REAL,
    wasted_memory_gb_hours  REAL,
    language_breakdown      JSONB,               -- {"Python": 40, "R": 20, ...}
    tool_breakdown          JSONB,
    avg_queue_wait_sec      REAL,
    failure_rate            REAL,
    top_waste_fingerprints  JSONB,               -- top 10 by total waste
    utilization_rate        REAL,

    UNIQUE(partition, period, period_start)
);
```

### Redis Keys

```
slurp:rec:{fingerprint}           -> JSON recommendation (TTL: 24h, refreshed on new data)
slurp:ingest                      -> List (queue) of job payloads awaiting processing
slurp:cluster:partitions          -> Hash of partition configs (refreshed hourly)
slurp:stats:languages             -> Sorted set of language counts
slurp:stats:tools                 -> Sorted set of tool counts
slurp:profile:user:{username}     -> JSON user profile summary (TTL: 25h)
slurp:profile:workload:{fp}       -> JSON workload profile (TTL: 25h)
slurp:drift:{fingerprint}         -> Drift alert flag (TTL: 7d)
```

---

## Right-Sizing Algorithm

### Job Fingerprinting

```python
def compute_fingerprint(user, executable, modules, structure):
    """
    Levels of matching (from specific to general):
    1. Exact:   {user}:{executable}:{modules_hash}:{structure}
    2. User:    {user}:{executable}:{structure}
    3. Cluster: {executable}:{structure}
    """
    # Normalize job names: strip trailing numbers so
    # train_model_001 through train_model_099 match as same workload class
    normalized_name = re.sub(r'[_-]?\d+$', '', job_name) if job_name else ""
    modules_hash = hashlib.md5("|".join(sorted(modules))).hexdigest()[:8]
    structure = "gpu" if gpus_requested else "cpu"
    structure += "_array" if is_array_job else "_single"
    structure += f"_n{num_nodes}" if num_nodes > 1 else ""
    return f"{user}:{normalized_name}:{executable}:{modules_hash}:{structure}"
```

### Recommendation Generation

For each resource dimension, given N historical matches:

| Resource | Formula | Headroom | Rounding |
|----------|---------|----------|----------|
| Memory | `ceil(p95 * 1.2)` | 20% above p95 | Nearest 4GB |
| CPU | Based on efficiency: if eff < 25%, suggest `max(1, floor(current * eff * 1.5))` | 50% above observed parallelism | Nearest power of 2 |
| GPU | If duty cycle < 20%, suggest 0 (CPU partition). If < N GPUs used, suggest observed count | None — match observed | Integer |
| Time | `ceil(p95_elapsed * 1.5)` | 50% above p95 | Nearest hour |

### Waste Impact Scoring

```python
def waste_score(resource, requested, recommended, elapsed, frequency):
    weights = {"gpu": 10, "memory": 3, "cpu": 1, "time": 0.1}
    delta = max(0, requested - recommended)
    return delta * elapsed * frequency * weights[resource]
```

The highest waste-score recommendation is the "primary recommendation" shown to the user.

---

## Language/Tool Detection Strategy

**Privacy principle: Module loads, process names, and container image names — not file contents.**

### Signal Tiers

| Tier | Source | Confidence | When collected | Container-aware? |
|------|--------|------------|----------------|-----------------|
| 1 | Lmod module loads (`$LOADEDMODULES`) | Highest | SPANK task_init + Epilog | Host-side only; not visible inside containers |
| 1.5 | Container image name (Singularity `.sif`, Podman image) | High | Submission script parse + process cmdline | **Primary signal for containerized jobs** |
| 2 | Process table (`/proc/*/cmdline` in job cgroup) | High | SPANK periodic snapshot | Yes — container processes visible via cgroup |
| 3 | Submission script shebang + commands | Medium | job_submit plugin | Captures `singularity exec` / `podman run` commands |
| 4 | Environment variables | Low | SPANK task_init | `SINGULARITY_CONTAINER`, `APPTAINER_NAME` available host-side |

### Module-to-Language Mapping (FASRC-specific)

```python
MODULE_MAP = {
    "python": "Python", "anaconda": "Python", "conda": "Python",
    "R": "R", "rstudio": "R",
    "matlab": "MATLAB",
    "julia": "Julia",
    "gcc": "C/C++", "intel": "C/C++",
    "cuda": "CUDA", "cudnn": "CUDA",
    "openmpi": "MPI", "mvapich2": "MPI",
    "pytorch": "PyTorch", "tensorflow": "TensorFlow", "jax": "JAX",
    "singularity": "Container:Singularity", "apptainer": "Container:Singularity",
    "podman": "Container:Podman",
    "stata": "Stata", "sas": "SAS",
    "gaussian": "Gaussian", "vasp": "VASP", "gromacs": "GROMACS",
}

# Container image name → tool inference
IMAGE_MAP = {
    "pytorch": ("PyTorch", "Python"), "tensorflow": ("TensorFlow", "Python"),
    "jax": ("JAX", "Python"), "python": ("Python",), "conda": ("Python",),
    "rocker": ("R",), "r-base": ("R",), "rstudio": ("R",),
    "julia": ("Julia",), "matlab": ("MATLAB",),
    "gromacs": ("GROMACS",), "vasp": ("VASP",), "gaussian": ("Gaussian",),
    "bioconductor": ("R", "Bioinformatics"),
    "nextflow": ("Nextflow",), "snakemake": ("Snakemake",),
}

# Known registries that carry strong signal
REGISTRY_MAP = {
    "nvcr.io/nvidia": "NVIDIA GPU container",
    "docker.io/rocker": "R container",
    "quay.io/biocontainers": "Bioinformatics tool",
}
```

### Container detection cascade

For jobs flagged as containerized:
1. Confirm runtime from modules, process table, or env vars (`SINGULARITY_CONTAINER`, `container=podman`)
2. Extract image name from submission script or `/proc/*/cmdline`
3. Map image name against `IMAGE_MAP` and `REGISTRY_MAP`
4. Walk past container runtime in process tree → detect child processes (the actual workload)
5. Combine: image name + child process agreement = **High**. Image name alone = **Medium**. Runtime only = **Low** ("containerized, unknown stack")

### Aggregation Queries (for slurp-dash)

- **Cluster-wide**: "40% Python, 20% R, 15% MATLAB" (capacity planning)
- **Partition-level**: "GPU partition: 60% PyTorch, 25% TensorFlow" (hardware procurement)
- **Trend**: "Julia usage +300% this semester" (training/support)
- **Container adoption**: "55% of GPU jobs now run in Singularity, up from 30% last semester" (infrastructure planning)
- **Per-user** (private to that user): "Your jobs: 80% Python, 20% R"

---

## Technology Choices

| Layer | Choice | Rationale |
|-------|--------|-----------|
| Slurm plugins | Lua (job_submit), C (SPANK), Bash (Epilog) | Native Slurm integration; no external deps on compute nodes |
| Brain service | Python 3.11+ / FastAPI | Standard for data services; async support; good Slurm tooling (pyslurm) |
| Dashboard | FastAPI + HTMX + Tailwind | Server-rendered, minimal JS; boring is good |
| Database | PostgreSQL 16 | Boring is good. JSON support for flexible evidence storage |
| Cache/Queue | Redis 7 | Sub-millisecond advisor lookups; simple queue for ingestion |
| AI inference | Claude API (via Anthropic SDK) | Natural language queries ("why are my jobs slow?"), not core recommendations |
| Monitoring | Prometheus + Grafana (optional) | Slurp's own health metrics |
| Deployment | systemd services | Runs on FASRC infrastructure, no containers needed |

### Where AI fits (and doesn't)

**AI does:**
- Natural language interaction: "Why are my GPU jobs inefficient?" → synthesizes across job history
- Pattern recognition across users: detecting cluster-wide trends that statistical methods miss
- Generating human-readable explanations of recommendations

**AI does NOT:**
- Core recommendation engine (that's p95 statistics)
- Advisor responses (that's Redis cache lookups)
- Data collection (that's Bash/C scripts)

---

## Project Directory Structure

```
slurp/
├── README.md
├── pyproject.toml              # Python project config (brain + dash)
│
├── plugins/                    # Slurm-native plugins (deployed to cluster)
│   ├── job_submit.lua          # slurp-advisor: pre-submit recommendation
│   ├── spank_slurp.c           # slurp-monitor: runtime process/GPU sampling
│   ├── spank_slurp.conf        # SPANK plugin config
│   ├── epilog.sh               # slurp-collector: post-job data gathering
│   ├── epilog_slurmctld.sh     # Centralized post-job trigger
│   └── Makefile                # Build SPANK .so
│
├── src/
│   └── slurp/
│       ├── __init__.py
│       ├── brain/              # slurp-brain service
│       │   ├── __init__.py
│       │   ├── app.py          # FastAPI application
│       │   ├── api/
│       │   │   ├── advisor.py  # GET /api/recommend/{fingerprint}
│       │   │   ├── ingest.py   # POST /api/ingest (job data)
│       │   │   └── query.py    # POST /api/query (NL questions via Claude)
│       │   ├── engine/
│       │   │   ├── fingerprint.py   # Job fingerprinting logic
│       │   │   ├── recommend.py     # Statistical recommendation engine
│       │   │   ├── detect.py        # Language/tool detection
│       │   │   ├── waste.py         # Waste impact scoring
│       │   │   └── profiles.py     # User, workload, cluster profile builder + drift detection
│       │   └── worker.py       # Redis queue consumer (ingestion worker)
│       │
│       ├── dash/               # slurp-dash web UI
│       │   ├── __init__.py
│       │   ├── app.py          # FastAPI application
│       │   ├── templates/      # Jinja2 + HTMX templates
│       │   │   ├── base.html
│       │   │   ├── cluster.html     # Admin: cluster-wide stats
│       │   │   ├── user.html        # Researcher: personal usage
│       │   │   └── job.html         # Single job detail
│       │   └── static/
│       │       └── style.css
│       │
│       ├── store/              # Database layer
│       │   ├── __init__.py
│       │   ├── db.py           # PostgreSQL connection
│       │   ├── redis.py        # Redis connection
│       │   ├── models.py       # SQLAlchemy models
│       │   └── queries.py      # Named queries
│       │
│       └── shared/             # Shared utilities
│           ├── __init__.py
│           ├── config.py       # Configuration from env vars
│           └── constants.py    # Module maps, image maps, registry maps, thresholds
│
├── migrations/                 # Alembic database migrations
│   ├── env.py
│   └── versions/
│
├── scripts/
│   ├── backfill.py             # Load 90d historical sacct data
│   ├── rebuild_profiles.py     # Cron entrypoint for profile rebuilds
│   └── slurp                   # Wrapper CLI: `slurp submit job.sh`
│
├── tests/
│   ├── test_fingerprint.py
│   ├── test_recommend.py
│   ├── test_detect.py
│   ├── test_profiles.py
│   └── test_api.py
│
├── deploy/                     # Deployment configs
│   ├── slurp-brain.service     # systemd unit
│   ├── slurp-dash.service      # systemd unit
│   ├── slurp-worker.service    # systemd unit
│   └── install.sh              # Plugin deployment script
│
└── docs/
    ├── architecture.md         # This document
    └── fasrc-integration.md    # FASRC-specific setup notes
```

---

## Implementation Plan

### Phase 1: Foundation (Week 1)
**Goal: Data flows end to end, nothing smart yet**

1. Initialize the repo with `pyproject.toml`, directory structure
2. Write `plugins/epilog.sh` — collect sacct data + module/env signals, write JSON to filesystem spool (`/var/spool/slurp/outbox/`)
3. Write `scripts/backfill.py` — load 90 days of historical sacct data so recommendations can be validated before live deployment
4. Write `src/slurp/brain/worker.py` — ingest from spool directory (cron every 60s), write to PostgreSQL
5. Write `src/slurp/store/` — database models, migrations, connection
6. Set up PostgreSQL schema + Alembic migrations
7. Test: submit a job on FASRC, verify data lands in PostgreSQL

**Files to create:**
- `pyproject.toml`
- `plugins/epilog.sh`
- `plugins/epilog_slurmctld.sh`
- `scripts/backfill.py`
- `src/slurp/__init__.py`
- `src/slurp/brain/worker.py`
- `src/slurp/store/db.py`, `models.py`, `queries.py`, `redis.py`
- `src/slurp/shared/config.py`, `constants.py`
- `migrations/env.py` + initial migration

**Architecture note:** Use filesystem spool (`/var/spool/slurp/outbox/`) instead of requiring Redis on compute nodes. Jobs write JSON files; the ingest cron drains them. Debuggable with `ls` and `cat`. Handles FASRC throughput (thousands/day) without operational overhead.

### Phase 2: Intelligence (Week 2)
**Goal: Recommendations generated from real data**

1. Write `src/slurp/brain/engine/fingerprint.py` — job fingerprinting
2. Write `src/slurp/brain/engine/recommend.py` — statistical recommendation engine
3. Write `src/slurp/brain/engine/waste.py` — waste impact scoring
4. Write `src/slurp/brain/engine/detect.py` — language/tool detection
5. Update worker to run detection + recommendation after ingestion
6. Write `src/slurp/brain/api/advisor.py` — serve recommendations via REST
7. Write `scripts/slurp` — wrapper script (`slurp submit job.sh`) that researchers opt into before we deploy the Lua plugin. Lower risk, iterable daily without restarting slurmctld
8. Test: backfill with historical sacct data, verify recommendations are sane

**Architecture note:** Two-phase advisor rollout. Phase 2a is the `slurp submit` wrapper (opt-in, zero Slurm config changes). Phase 2b is `plugins/job_submit.lua` (transparent, runs for everyone). Start with 2a to de-risk.

**Files to create:**
- `src/slurp/brain/engine/*.py`
- `src/slurp/brain/api/advisor.py`
- `src/slurp/brain/api/ingest.py`
- `src/slurp/brain/app.py`
- `plugins/job_submit.lua`
- `tests/test_fingerprint.py`, `test_recommend.py`, `test_detect.py`

### Phase 2.5: Profiling (Week 2-3, parallel with Phase 2)
**Goal: Accumulated data compounds into institutional knowledge**

1. Write `src/slurp/brain/engine/profiles.py` — profile builder for all three scopes
2. Implement workload profiles: incremental update on each job ingestion, full rebuild daily
3. Implement user profiles: daily rebuild at 3am via cron
4. Implement cluster profiles: hourly rolling + daily full + monthly archive
5. Add drift detection: flag when any resource dimension's p95 shifts >50% in recent window
6. Add staleness tracking: degrade confidence on profiles with no new data in 30+ days
7. Wire profiles into the recommendation path: workload profiles feed Redis advisor cache
8. Add profile tables to Alembic migrations
9. Test: backfill data, verify profiles compute correctly, verify drift detection fires on synthetic shifts

**Files to create:**
- `src/slurp/brain/engine/profiles.py`
- `scripts/rebuild_profiles.py` (cron entrypoint)
- `tests/test_profiles.py`

**Key design decisions:**
- Workload profiles are the bridge between slow analysis and fast advisor responses
- User profiles enable cohort-based fallback (new lab member gets lab's patterns)
- Cluster profiles power the admin dashboard and procurement intelligence
- Drift is information, not an error — surface it, don't judge it

### Phase 3: Visibility (Week 3)
**Goal: Humans can see what Slurp knows**

1. Write `src/slurp/dash/` — web dashboard
2. Admin view: cluster-wide resource efficiency, language breakdown, waste leaderboard, top waste fingerprints (from cluster profiles)
3. Researcher view: personal job history, efficiency score + trends (from user profiles), recommendations received
4. Drift alerts view: workloads that have shifted behavior recently
5. Write `src/slurp/brain/api/query.py` — Claude-powered NL query endpoint
6. Test: researchers can log in (FASRC auth) and see their own data only

**Files to create:**
- `src/slurp/dash/app.py`
- `src/slurp/dash/templates/*.html`
- `src/slurp/brain/api/query.py`

### Phase 4: Deep Monitoring (Week 4)
**Goal: Runtime intelligence, not just pre/post**

1. Write `plugins/spank_slurp.c` — SPANK plugin for process + GPU monitoring
2. Write `plugins/spank_slurp.conf`
3. Write `plugins/Makefile`
4. Integrate SPANK data into the ingestion pipeline
5. Test: verify process snapshots and GPU utilization data flows through

**Files to create:**
- `plugins/spank_slurp.c`
- `plugins/spank_slurp.conf`
- `plugins/Makefile`

### Phase 5: Deploy + Harden (Week 5)
**Goal: Running on FASRC, fail-safe, monitored**

1. Write systemd units for brain, dash, worker
2. Write `deploy/install.sh` for plugin deployment
3. Add health checks, timeout handling, fail-open verification
4. Load test the advisor path (must stay <10ms under load)
5. Document FASRC-specific integration

---

## Verification

### Unit Tests
- `test_fingerprint.py`: verify fingerprinting produces stable, meaningful keys; job name normalization strips trailing numbers
- `test_recommend.py`: given mock sacct data, verify p95-based recommendations
- `test_detect.py`: given mock module/process data, verify language detection; verify container image name parsing (Singularity `.sif`, Podman images, NVIDIA registry); verify process tree walking past container runtime; verify "containerized-unknown" confidence level when only runtime detected
- `test_profiles.py`: verify profile computation from mock job history; verify drift detection triggers on synthetic shifts; verify staleness flagging after 30d gap; verify privacy (user profiles not exposed cross-user)
- `test_api.py`: verify advisor endpoint returns cached recommendations <10ms

### Integration Tests
- Submit a real job on FASRC test partition → verify Epilog collects data → verify brain ingests → verify recommendation appears for next similar job
- Kill slurp-brain → submit a job → verify job runs normally (fail-open)
- Submit a first-time job type → verify "no recommendation" response, not an error

### Acceptance Criteria
- Advisor response < 10ms p99
- Epilog collection < 30 seconds
- Recommendations cite historical evidence (N jobs, p95 stats)
- Language detection matches manual inspection for 90%+ of jobs
- Zero job failures caused by Slurp (fail-open verified)

---

## What's Already Done (Smaak)

- **Package**: `goose-group.slurp` created with full philosophy, constraints, behavior
- **Skill**: `assess-resources` — job fingerprinting, historical lookup, recommendation generation, waste scoring, confidence levels
- **Skill**: `detect-languages` — 4-tier signal detection, module mapping, privacy-preserving aggregation
- **Skill**: `build-profiles` — three profile types (user, workload, cluster), refresh schedules, drift detection, staleness tracking, privacy rules

These encode the judgment framework. The code implements it.
