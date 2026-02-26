# Slurp Architecture

**AI-backed resource advisor for the Harvard FASRC Cannon cluster.**

Slurp lives inside the Slurm HPC pipeline. It does two things: helps researchers
right-size their job resource requests, and gathers aggregate telemetry on what
languages and tools the cluster runs. It never blocks a job. It never reads
research data. If Slurp is down, nothing changes.

---

## 1. Components

### slurp-collector

**What:** Epilog script that runs after every completed job.

**Where:** Every compute node, triggered by Slurm's Epilog mechanism.

**Responsibilities:**
- Query `sacct` for the just-completed job's actual resource usage (CPU time,
  MaxRSS, GPU utilization via `nvidia-smi`, wall time)
- Detect languages and tools used (see Section 4)
- Write a JSON record to a local spool directory (`/var/spool/slurp/outbox/`)
- Exit 0 always. Failures are logged, never propagated to Slurm.

**Runtime budget:** <5 seconds. Most of this is the sacct query and a single
pass through `/proc` data captured during the job.

**Implementation:** Bash script with a Python helper for tool detection. The
bash wrapper guarantees exit 0. The Python helper can fail without consequence.

```
/etc/slurm/epilog.d/50-slurp-collect.sh    # Bash wrapper (always exit 0)
/opt/slurp/bin/slurp-collect                # Python tool detection + JSON emit
/var/spool/slurp/outbox/                    # Local spool (one JSON file per job)
```

**Record schema (one per job):**
```json
{
  "schema_version": 1,
  "job_id": 12345678,
  "array_task_id": null,
  "user": "jsmith",
  "group": "lab_of_x",
  "partition": "gpu",
  "account": "PI_lab",
  "submit_time": "2026-02-24T10:00:00Z",
  "start_time": "2026-02-24T10:05:00Z",
  "end_time": "2026-02-24T11:45:00Z",
  "exit_code": "0:0",
  "requested": {
    "cpus": 8,
    "mem_mb": 131072,
    "gpus": 1,
    "gpu_type": "a100",
    "time_minutes": 480
  },
  "actual": {
    "cpu_time_seconds": 14400,
    "max_rss_mb": 24576,
    "gpu_util_pct_avg": 72,
    "gpu_mem_max_mb": 16384,
    "wall_time_minutes": 100
  },
  "tools_detected": ["python3", "pytorch", "cuda"],
  "modules_loaded": ["python/3.11.5-fasrc01", "cuda/12.2.0-fasrc01"],
  "job_name": "train_model",
  "submit_script_shebang": "#!/bin/bash",
  "work_dir": "/n/holylabs/LABS/lab_x/Users/jsmith/project",
  "collected_at": "2026-02-24T11:45:03Z",
  "collector_version": "0.1.0"
}
```

### slurp-ingest

**What:** Daemon that drains the local spool directories from all compute nodes
and writes records into PostgreSQL.

**Where:** Runs on a service node (not compute nodes). Pulls from compute nodes
via a shared filesystem path or rsync.

**Responsibilities:**
- Watch `/var/spool/slurp/outbox/` (aggregated via shared scratch or periodic
  rsync from compute nodes)
- Validate and deduplicate records
- Batch insert into PostgreSQL
- Move processed files to `/var/spool/slurp/processed/`
- Prune processed files older than 7 days

**Why separate from collector?** The collector runs as an epilog on every compute
node. It must be fast and stateless. Database writes happen elsewhere, on our
schedule, with retry logic.

**Implementation:** Python daemon using `watchdog` or a simple polling loop.
Alternatively, a cron job running every 60 seconds. Cron is more boring. Cron
wins.

### slurp-brain

**What:** Background service that computes recommendations from historical data.

**Where:** Service node. Runs continuously.

**Responsibilities:**
- Periodically (every 15 minutes) rebuild the recommendation cache:
  - For each active user, compute resource recommendations for their common job
    fingerprints
  - Store recommendations in Redis keyed by `user:fingerprint`
- Run nightly aggregate analytics:
  - Cluster-wide tool/language usage summaries
  - Per-partition waste metrics (requested vs. used)
  - Anomaly detection (jobs using >10x what's typical)
- Serve the `/api/recommend` endpoint for slurp-advisor
- Serve the `/api/explain` endpoint that calls Claude API for natural-language
  explanations of recommendations when requested by the dashboard

**Implementation:** Python (FastAPI). The recommendation engine is pure
statistics (see Section 5). Claude API is used only for the explain endpoint
and optional natural-language chat in the dashboard. The core path has zero
LLM dependency.

**API surface:**
```
GET  /api/v1/recommend?user={user}&fingerprint={fp}
     -> { recommendation, confidence, evidence }
     Latency target: <10ms (Redis lookup)

GET  /api/v1/explain?job_id={id}
     -> { explanation_text }
     Latency target: <3s (Claude API call, async OK)

GET  /api/v1/stats/cluster?period={7d|30d|90d}
     -> { partition_waste, tool_usage, top_anomalies }

GET  /api/v1/stats/user/{user}?period={7d|30d|90d}
     -> { jobs, recommendations_given, waste_reduction }

POST /api/v1/feedback
     -> User accepted/rejected a recommendation (for model improvement)
```

### slurp-advisor

**What:** The pre-submission hook that surfaces recommendations to users.

**Where:** Runs within the Slurm controller (slurmctld) as a `job_submit`
plugin, OR as a wrapper script around `sbatch`.

**Recommendation: Start with the wrapper script.** A Lua `job_submit` plugin
is cleaner but requires slurmctld restart to deploy and debug. A wrapper script
can be iterated daily. Move to the Lua plugin once the logic is proven.

**Phase 1 -- Wrapper script (`slurp` command):**
```bash
# Researchers use:
slurp submit my_job.sh

# Which is equivalent to:
# 1. Parse my_job.sh for SBATCH directives
# 2. Query slurp-brain for recommendation
# 3. Print recommendation (if any)
# 4. Submit with sbatch (always, even if slurp-brain is unreachable)
```

**Phase 2 -- Lua job_submit plugin:**
```
JobSubmitPlugins=lua
# /etc/slurm/job_submit.lua calls slurp-brain API
# On timeout/error: return slurm.SUCCESS (fail open)
# On recommendation: set job comment with suggestion, optionally
# modify resource request if user has opted in to auto-adjust
```

**Latency budget:** The wrapper script or Lua plugin must respond in <100ms.
This is why recommendations are pre-computed and served from Redis. The advisor
never triggers inference. It does a single Redis GET.

**Implementation:** Phase 1 is a Python CLI tool. Phase 2 is Lua (Slurm's
native job_submit Lua interface).

### slurp-dash

**What:** Web dashboard for admins and researchers.

**Where:** Service node, behind FASRC's authentication proxy (Harvard PIN/key).

**Views:**

**Researcher view (authenticated, sees only own data):**
- Job history with requested vs. actual resource usage
- Recommendations given and whether they were followed
- Personal waste score trend
- "Ask Slurp" -- natural language Q&A about their usage patterns (Claude API)

**Admin view:**
- Cluster-wide resource waste by partition, by group, by time period
- Language/tool usage heatmap
- Top anomalies (biggest over-requesters, longest-running jobs)
- Recommendation acceptance rate

**Implementation:** Python (FastAPI) serving server-rendered HTML with HTMX for
interactivity. No React, no SPA, no build step. Boring is good.

### slurp-store

**What:** PostgreSQL database.

**Where:** FASRC database service or a dedicated VM.

**Schema (core tables):**

```sql
-- Raw job records from collector
CREATE TABLE jobs (
    job_id          BIGINT PRIMARY KEY,
    array_task_id   INTEGER,
    user_name       TEXT NOT NULL,
    group_name      TEXT,
    account         TEXT,
    partition       TEXT,
    job_name        TEXT,
    work_dir        TEXT,
    submit_time     TIMESTAMPTZ,
    start_time      TIMESTAMPTZ,
    end_time        TIMESTAMPTZ,
    exit_code       TEXT,
    req_cpus        INTEGER,
    req_mem_mb      INTEGER,
    req_gpus        INTEGER,
    req_gpu_type    TEXT,
    req_time_min    INTEGER,
    actual_cpu_sec  BIGINT,
    actual_rss_mb   INTEGER,
    actual_gpu_pct  REAL,
    actual_gpu_mem  INTEGER,
    actual_wall_min INTEGER,
    shebang         TEXT,
    collected_at    TIMESTAMPTZ DEFAULT NOW(),
    collector_ver   TEXT
);

-- Detected tools/languages per job (many-to-one)
CREATE TABLE job_tools (
    job_id      BIGINT REFERENCES jobs(job_id),
    tool_name   TEXT NOT NULL,
    source      TEXT NOT NULL,  -- 'module', 'process', 'shebang', 'conda'
    PRIMARY KEY (job_id, tool_name, source)
);

-- Module loads per job
CREATE TABLE job_modules (
    job_id      BIGINT REFERENCES jobs(job_id),
    module_name TEXT NOT NULL,
    PRIMARY KEY (job_id, module_name)
);

-- Pre-computed recommendations (materialized by slurp-brain)
CREATE TABLE recommendations (
    user_name       TEXT NOT NULL,
    fingerprint     TEXT NOT NULL,
    rec_cpus        INTEGER,
    rec_mem_mb      INTEGER,
    rec_gpus        INTEGER,
    rec_time_min    INTEGER,
    confidence      REAL,
    sample_size     INTEGER,
    evidence_json   JSONB,
    computed_at     TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (user_name, fingerprint)
);

-- Researcher feedback on recommendations
CREATE TABLE feedback (
    id              BIGSERIAL PRIMARY KEY,
    job_id          BIGINT REFERENCES jobs(job_id),
    user_name       TEXT NOT NULL,
    recommendation  JSONB,
    accepted        BOOLEAN,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- Aggregate stats (materialized nightly)
CREATE TABLE cluster_stats (
    period_start    DATE NOT NULL,
    period_end      DATE NOT NULL,
    partition       TEXT,
    stat_type       TEXT NOT NULL,  -- 'waste_cpu', 'waste_mem', 'tool_usage', etc.
    stat_value      JSONB NOT NULL,
    computed_at     TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (period_start, partition, stat_type)
);

-- Indexes
CREATE INDEX idx_jobs_user ON jobs(user_name);
CREATE INDEX idx_jobs_user_name ON jobs(user_name, job_name);
CREATE INDEX idx_jobs_partition ON jobs(partition);
CREATE INDEX idx_jobs_end_time ON jobs(end_time);
CREATE INDEX idx_job_tools_tool ON job_tools(tool_name);
```

---

## 2. Data Flow

```
                           SUBMISSION                          EXECUTION                    POST-JOB
                          ==========                          =========                    ========

  Researcher              slurp-advisor                       Compute Node                 slurp-collector
  ----------              -------------                       ------------                 ---------------
      |                        |                                   |                            |
      |  sbatch job.sh         |                                   |                            |
      |  (or: slurp submit)    |                                   |                            |
      +----------------------->|                                   |                            |
      |                        |                                   |                            |
      |  1. Parse SBATCH       |                                   |                            |
      |     directives         |                                   |                            |
      |                        |                                   |                            |
      |  2. Compute fingerprint|                                   |                            |
      |     (user + job_name   |                                   |                            |
      |      + partition +     |                                   |                            |
      |      resource tier)    |                                   |                            |
      |                        |                                   |                            |
      |  3. Redis GET          |                                   |                            |
      |     user:fingerprint   |                                   |                            |
      |     (<10ms)            |                                   |                            |
      |                        |                                   |                            |
      |  [recommendation]      |                                   |                            |
      |<-----------------------+                                   |                            |
      |                        |                                   |                            |
      |  "Based on your last   |                                   |                            |
      |   12 jobs, 32GB is     |                                   |                            |
      |   enough (p95=28GB).   |                                   |                            |
      |   Submit as-is? [Y/n]" |                                   |                            |
      |                        |                                   |                            |
      |  4. sbatch job.sh      |                                   |                            |
      |     (always submits)   |                                   |                            |
      |                        +---------------------------------->|                            |
      |                        |                                   |                            |
      |                        |                                   |  [job runs]                |
      |                        |                                   |                            |
      |                        |                                   |  SPANK plugin captures:    |
      |                        |                                   |  - module list at start    |
      |                        |                                   |  - /proc snapshot(s)       |
      |                        |                                   |  -> /var/spool/slurp/run/  |
      |                        |                                   |                            |
      |                        |                                   |  [job completes]           |
      |                        |                                   |                            |
      |                        |                                   +--------------------------->|
      |                        |                                   |                            |
      |                        |                                   |  5. sacct query            |
      |                        |                                   |  6. Read SPANK snapshots   |
      |                        |                                   |  7. Detect tools           |
      |                        |                                   |  8. Write JSON to          |
      |                        |                                   |     /var/spool/slurp/      |
      |                        |                                   |     outbox/                |
      |                        |                                   |                            |


                          INGESTION                            BRAIN                        DASHBOARD
                          =========                            =====                        =========

  slurp-ingest            slurp-store                         slurp-brain                  slurp-dash
  ------------            -----------                         -----------                  ----------
      |                        |                                   |                            |
      |  9. Poll outbox/       |                                   |                            |
      |     (every 60s)        |                                   |                            |
      |                        |                                   |                            |
      |  10. Validate +        |                                   |                            |
      |      batch INSERT      |                                   |                            |
      +----------------------->|                                   |                            |
      |                        |                                   |                            |
      |                        |  11. Every 15min:                 |                            |
      |                        |      query recent jobs            |                            |
      |                        |<----------------------------------+                            |
      |                        |                                   |                            |
      |                        |  12. Compute fingerprints         |                            |
      |                        |      Aggregate stats              |                            |
      |                        |      Build recommendations        |                            |
      |                        |                                   |                            |
      |                        |  13. Write to Redis cache  ------>| Redis                     |
      |                        |      user:fingerprint -> rec      |                            |
      |                        |                                   |                            |
      |                        |  14. Update recommendations       |                            |
      |                        |      table in PG                  |                            |
      |                        +<----------------------------------+                            |
      |                        |                                   |                            |
      |                        |                                   |                            |
      |                        |  15. Dashboard queries  <---------+----------------------------+
      |                        |      PG for history               |  API for stats             |
      |                        +-----------------------------------+--------------------------->|
      |                        |                                   |                            |
```

**Simplified linear flow:**

```
sbatch -> [advisor: Redis lookup, print recommendation] -> slurmctld -> compute
-> [SPANK: capture modules + /proc snapshots] -> [epilog: sacct + tool detect
-> JSON to spool] -> [ingest: spool -> PostgreSQL] -> [brain: PG -> stats ->
Redis cache] -> [advisor uses cache for next submission]
```

The feedback loop closes: every job's actual usage improves recommendations for
the next similar job.

---

## 3. Slurm Integration Points

### job_submit plugin (Phase 2 -- Lua)

**File:** `/etc/slurm/job_submit.lua`

**When it runs:** Synchronously inside slurmctld when a job is submitted. Before
the job is accepted into the queue.

**What Slurp does here:**
1. Compute the job fingerprint from the submission fields (user, job_name,
   partition, requested resource tier)
2. Query Redis for a cached recommendation (local socket, <5ms)
3. If recommendation exists and confidence is above threshold:
   - Set `job_desc.comment` to include the recommendation text
   - If user has opted into auto-adjust (`--slurp-auto` flag or user preference
     in Redis), modify `job_desc.min_memory_per_node` etc.
   - Log the recommendation event
4. Return `slurm.SUCCESS` always.

**Failure mode:** Any error in the Lua script returns `slurm.SUCCESS`
immediately. The pcall/xpcall pattern wraps all logic. Timeout after 50ms.

```lua
function slurm_job_submit(job_desc, part_list, submit_uid)
    local ok, err = pcall(function()
        -- all slurp logic here, wrapped in pcall
        local fp = fingerprint(job_desc)
        local rec = redis_get("slurp:rec:" .. submit_uid .. ":" .. fp)
        if rec then
            job_desc.comment = "SLURP:" .. rec
        end
    end)
    if not ok then
        slurm.log_info("slurp: job_submit error: %s", tostring(err))
    end
    return slurm.SUCCESS
end
```

### PrologSlurmctld

**File:** `/etc/slurm/prologslurmctld.d/50-slurp.sh`

**When it runs:** On the slurmctld node after job is allocated resources, before
it starts on compute nodes.

**What Slurp does here:** Nothing in Phase 1. In Phase 2, optionally write a
"job started" event to the ingest pipeline for real-time dashboard updates. This
is low priority.

### Prolog (on compute node)

**File:** `/etc/slurm/prolog.d/50-slurp.sh`

**When it runs:** On the compute node, as root, before the job's processes start.

**What Slurp does here:**
1. Create the per-job SPANK data directory: `/var/spool/slurp/run/$SLURM_JOB_ID/`
2. Capture initial environment snapshot:
   - `module list` output (what modules are already loaded)
   - Record the job's environment variables relevant to tool detection:
     `CONDA_DEFAULT_ENV`, `VIRTUAL_ENV`, `R_HOME`, `JULIA_DEPOT_PATH`
3. Start a lightweight background monitor (optional, Phase 2):
   - Every 60 seconds, snapshot `/proc/*/cmdline` for processes owned by the job
     user in the job's cgroup
   - Write snapshots to `/var/spool/slurp/run/$SLURM_JOB_ID/proc_snapshots/`
   - This process self-terminates when the job's cgroup is empty

**Runtime budget:** <2 seconds for steps 1-2. The background monitor in step 3
uses negligible resources.

**Failure mode:** `set -e` is NOT used. Every command is wrapped in
`|| true`. Exit 0 always.

```bash
#!/bin/bash
# /etc/slurm/prolog.d/50-slurp.sh
SLURP_DIR="/var/spool/slurp/run/${SLURM_JOB_ID}"
mkdir -p "${SLURP_DIR}" 2>/dev/null || true
module list 2>"${SLURP_DIR}/modules_at_start.txt" || true
env | grep -E '^(CONDA_|VIRTUAL_ENV|R_HOME|JULIA_)' \
    > "${SLURP_DIR}/env_snapshot.txt" 2>/dev/null || true
exit 0
```

### Epilog (on compute node)

**File:** `/etc/slurm/epilog.d/50-slurp-collect.sh`

**When it runs:** On the compute node, as root, after the job's processes have
ended.

**What Slurp does here:** This is slurp-collector's entry point.

1. Query `sacct` for the completed job's resource usage:
   ```
   sacct -j $SLURM_JOB_ID --format=JobID,MaxRSS,MaxVMSize,CPUTime,Elapsed,
   ExitCode,ReqMem,ReqCPUS,ReqGRES,Partition,Account -P --noheader
   ```
2. Read SPANK data from `/var/spool/slurp/run/$SLURM_JOB_ID/`:
   - Module list from prolog
   - Process table snapshots (if background monitor ran)
   - Environment snapshot
3. Read the shebang line of the submission script (first 2 bytes `#!` check,
   then first line only -- never reads further)
4. Invoke `slurp-collect` Python tool to:
   - Merge sacct data + SPANK snapshots + shebang into the JSON record
   - Classify detected tools (see Section 4)
   - Write JSON to `/var/spool/slurp/outbox/${SLURM_JOB_ID}.json`
5. Clean up `/var/spool/slurp/run/$SLURM_JOB_ID/`
6. Exit 0.

**Runtime budget:** <5 seconds total. The sacct call dominates.

**Failure mode:** Bash wrapper always exits 0. If `slurp-collect` fails, the
job record is lost. That is acceptable. We are advisory infrastructure.

```bash
#!/bin/bash
# /etc/slurm/epilog.d/50-slurp-collect.sh
/opt/slurp/bin/slurp-collect \
    --job-id="${SLURM_JOB_ID}" \
    --user="${SLURM_JOB_USER}" \
    --run-dir="/var/spool/slurp/run/${SLURM_JOB_ID}" \
    --outbox="/var/spool/slurp/outbox/" \
    2>/var/log/slurp/collector.log || true
rm -rf "/var/spool/slurp/run/${SLURM_JOB_ID}" 2>/dev/null || true
exit 0
```

### EpilogSlurmctld

**File:** `/etc/slurm/epilogslurmctld.d/50-slurp.sh`

**When it runs:** On the slurmctld node after the job completes. Runs as
SlurmUser (not root).

**What Slurp does here:** Trigger an immediate recommendation cache update for
this user+fingerprint, rather than waiting for the next 15-minute brain cycle.
This gives faster feedback for active users.

```bash
#!/bin/bash
# /etc/slurm/epilogslurmctld.d/50-slurp.sh
curl -s --max-time 2 -X POST \
    "http://localhost:8420/api/v1/invalidate?user=${SLURM_JOB_USER}&job_id=${SLURM_JOB_ID}" \
    2>/dev/null || true
exit 0
```

This is a fire-and-forget hint. If slurp-brain is down, the cache updates on the
next 15-minute cycle after it recovers.

### SPANK plugin

**File:** `/opt/slurp/lib/slurp_spank.so` (C shared library)

**When it runs:** SPANK plugins hook into multiple points in the job lifecycle.
Slurp uses the `spank_init_post_opt` and `spank_task_init` hooks.

**What Slurp does here:**
1. `spank_init_post_opt` (after job options are parsed):
   - Register the `--slurp-auto` option (opt-in to auto-adjustment)
   - Register the `--slurp-off` option (disable slurp for this job)
2. `spank_task_init` (when each task starts on the compute node):
   - Record a snapshot of loaded shared libraries via `/proc/self/maps`
     (this runs in the context of srun tasks, not sbatch scripts)
   - Write to `/var/spool/slurp/run/$SLURM_JOB_ID/task_libs.txt`

**Why C and not a script?** SPANK plugins must be compiled C shared libraries.
This is a Slurm requirement.

**Failure mode:** All functions return `ESPANK_SUCCESS` regardless of internal
errors. Errors are logged via `slurm_info()`.

```c
/* slurp_spank.c - minimal SPANK plugin */
#include <slurm/spank.h>

SPANK_PLUGIN(slurp, 1);

static int slurp_auto = 0;
static int slurp_off = 0;

struct spank_option spank_options[] = {
    { "slurp-auto", NULL, "Auto-adjust resources per Slurp recommendation",
      0, 0, (spank_opt_cb_f) NULL },
    { "slurp-off", NULL, "Disable Slurp for this job",
      0, 0, (spank_opt_cb_f) NULL },
    SPANK_OPTIONS_TABLE_END
};

int slurm_spank_task_init(spank_t sp, int ac, char **av) {
    /* Capture /proc/self/maps for library detection */
    /* Write to /var/spool/slurp/run/$JOBID/task_libs.txt */
    return ESPANK_SUCCESS;  /* always */
}
```

**SPANK configuration (`plugstack.conf`):**
```
required /opt/slurp/lib/slurp_spank.so
```

Note: `required` here means Slurm requires the plugin to load, but our plugin
always returns success. If the .so file is missing, Slurm will log an error but
the job will still run (configurable via `optional` keyword if preferred).

---

## 4. Language/Tool Detection Strategy

Detection happens across multiple signals, none of which read research code or
data. Every method inspects only metadata, process names, or system-level
configuration.

### Signal 1: Lmod module load logs

**Source:** `module list` captured in the Prolog, plus Lmod's per-user log
if available (`~/.lmod.d/`).

**What it tells us:** Which software stack the researcher loaded. On FASRC's
Cannon cluster, this is the primary way researchers access compilers, Python
builds, R, MATLAB, CUDA toolkits, and MPI implementations.

**Mapping:**
| Module pattern            | Tool/Language       |
|---------------------------|---------------------|
| `python/*`                | Python              |
| `R/*` or `R_core/*`       | R                   |
| `matlab/*`                | MATLAB              |
| `cuda/*`                  | CUDA                |
| `gcc/*`, `intel/*`        | C/C++/Fortran       |
| `openmpi/*`, `mvapich2/*` | MPI                 |
| `julia/*`                 | Julia               |
| `java/*` or `jdk/*`       | Java/JVM            |
| `stata/*`                 | Stata               |
| `mathematica/*`           | Mathematica         |
| `singularity/*`           | Containers          |
| `alphafold/*`             | AlphaFold (biology) |
| `gromacs/*`               | GROMACS (chemistry) |

**Confidence:** High. If a module is loaded, the software is being used.

### Signal 2: Process table snapshots

**Source:** `/proc/*/cmdline` for processes in the job's cgroup, captured
periodically by the prolog background monitor or at a single point by the
SPANK plugin.

**What it tells us:** What executables are actually running.

**Mapping (executable name -> tool):**
| Process name              | Tool/Language       |
|---------------------------|---------------------|
| `python`, `python3`       | Python              |
| `Rscript`, `R`            | R                   |
| `julia`                   | Julia               |
| `java`, `scala`           | JVM                 |
| `matlab`, `MATLAB`        | MATLAB              |
| `stata-mp`, `stata-se`    | Stata               |
| `nvcc`                    | CUDA compilation    |
| `mpirun`, `mpiexec`       | MPI                 |
| `nextflow`, `snakemake`   | Workflow engine     |
| `singularity`, `apptainer`| Containers          |
| `jupyter`                 | Jupyter             |
| `tensorflow`, `torch`     | ML framework (rare as process name) |

**Also captured:** Command-line arguments (first 256 bytes only) which reveal:
- `python -m torch.distributed.launch` -> PyTorch distributed training
- `Rscript --vanilla script.R` -> R scripting
- `snakemake --cores 8` -> Snakemake workflow

**Confidence:** High for executables. Medium for argument-based inference.

### Signal 3: Submission script shebang

**Source:** First line of the batch script, read by the epilog.

**What it tells us:** The shell or interpreter specified for the job script.

**Reading rule:** Read exactly one line. If it starts with `#!`, record the
interpreter path. If not, record "none." Never read line 2 or beyond.

**Mapping:**
| Shebang                   | Implication         |
|---------------------------|---------------------|
| `#!/bin/bash`             | Standard shell job  |
| `#!/usr/bin/env python`   | Direct Python job   |
| `#!/usr/bin/env Rscript`  | Direct R job        |
| `#!/usr/bin/env julia`    | Direct Julia job    |

**Confidence:** Low on its own (most jobs use `#!/bin/bash` even when running
Python). Useful as a confirming signal.

### Signal 4: Conda/pip/virtual environment detection

**Source:** Environment variables captured in the prolog (`CONDA_DEFAULT_ENV`,
`VIRTUAL_ENV`, `CONDA_PREFIX`) and process command lines.

**What it tells us:** Which Python environment is active, which can indicate
the scientific domain (bioinformatics environments look different from ML
environments).

**Captured data:**
- `CONDA_DEFAULT_ENV` value (e.g., "pytorch_env", "genomics")
- `VIRTUAL_ENV` path
- `pip list` is NOT run (too slow, too invasive). Environment name is enough.

**Confidence:** Medium. Environment names are user-chosen and inconsistent.
But `CONDA_DEFAULT_ENV=base` vs. a named environment is a useful signal.

### Signal 5: Shared library detection (SPANK)

**Source:** `/proc/self/maps` captured by the SPANK plugin during task init.

**What it tells us:** Which shared libraries (.so files) are loaded, revealing
frameworks that don't appear as separate processes.

**Mapping:**
| Library pattern            | Tool/Framework     |
|----------------------------|--------------------|
| `libtorch*.so`             | PyTorch            |
| `libtensorflow*.so`        | TensorFlow         |
| `libcudart*.so`            | CUDA runtime       |
| `libcudnn*.so`             | cuDNN (deep learning)|
| `libmpi*.so`               | MPI                |
| `libR*.so`                 | R runtime          |
| `libopenblas*.so`          | OpenBLAS           |
| `libmkl*.so`               | Intel MKL          |

**Confidence:** High. If the library is mapped, it is loaded.

### Aggregation logic

Each job gets a `tools_detected` array. A tool appears in this array if:
- It is detected by any single high-confidence signal, OR
- It is detected by two or more medium-confidence signals

The `source` field on each detection records how it was found, enabling
downstream analysis of detection quality.

---

## 5. Right-Sizing Algorithm

### 5.1 Job Fingerprinting

A "fingerprint" identifies a class of similar jobs so that historical data
from past jobs can inform future recommendations. The fingerprint is a
composite key:

```
fingerprint = hash(user, job_name_normalized, partition, resource_tier)
```

**Components:**

| Field                  | How it's computed                          |
|------------------------|--------------------------------------------|
| `user`                 | UNIX username, verbatim                    |
| `job_name_normalized`  | Job name with trailing numbers stripped.    |
|                        | `train_model_042` -> `train_model_`        |
|                        | `step3_align` -> `step_align`              |
|                        | Handles array jobs and iterative workflows.|
| `partition`            | Slurm partition name, verbatim             |
| `resource_tier`        | Coarse bucket: `small` (<8 cores, <32GB),  |
|                        | `medium` (8-32 cores, 32-128GB),           |
|                        | `large` (>32 cores or >128GB),             |
|                        | `gpu` (any GPU request)                    |

**Why include resource_tier?** A user might run the same job name at different
scales (debugging with 1 core vs. production with 32). These are different
workload profiles and should not be mixed.

**Normalization of job names:** Many researchers use auto-generated job names
(`job_001`, `job_002`) or array patterns (`analysis_%a`). The normalizer:
1. Strips trailing numeric suffixes: `train_42` -> `train_`
2. Replaces `%a`, `%A`, `%j` Slurm patterns with `_`
3. Lowercases
4. If the result is empty or a single character, uses `_default_`

### 5.2 Historical Lookup

For a given fingerprint, query the `jobs` table:

```sql
SELECT
    actual_rss_mb,
    actual_cpu_sec,
    actual_wall_min,
    actual_gpu_pct,
    actual_gpu_mem,
    req_cpus,
    req_mem_mb,
    req_gpus,
    req_time_min
FROM jobs
WHERE user_name = :user
  AND job_name LIKE :normalized_name_pattern
  AND partition = :partition
  AND exit_code = '0:0'          -- only successful jobs
  AND end_time > NOW() - INTERVAL '90 days'
ORDER BY end_time DESC
LIMIT 100;
```

**Fallbacks if insufficient data (<3 matching jobs):**
1. Broaden to same user + same partition (drop job_name)
2. Broaden to same group + same job_name_normalized + same partition
3. If still <3 jobs, return `no_recommendation` with a note

### 5.3 Statistical Model

For each resource dimension, compute the recommendation:

```
recommendation = p95(actual_usage) * (1 + headroom_factor)
```

**Headroom factors (configurable):**
| Resource   | Default headroom | Rationale                               |
|------------|------------------|-----------------------------------------|
| Memory     | 0.15 (15%)       | Memory OOM kills jobs. Be generous.     |
| CPU cores  | 0.0 (0%)         | Recommend actual parallelism observed.  |
| Wall time  | 0.25 (25%)       | Time overruns cause job kills. Generous. |
| GPU count  | 0.0 (0%)         | GPUs are scarce. Recommend actual need. |

**Per-dimension logic:**

**Memory:**
```python
usage_values = [job.actual_rss_mb for job in matching_jobs]
p95_mem = np.percentile(usage_values, 95)
rec_mem_mb = int(p95_mem * 1.15)
# Round up to nearest power-of-2 GB (Slurm convention on FASRC)
rec_mem_mb = next_power_of_2_gb(rec_mem_mb)
# Never recommend below 1GB or above partition max
rec_mem_mb = clamp(rec_mem_mb, 1024, partition_max_mem)
```

**CPU cores:**
```python
# Estimate actual parallelism: cpu_time / wall_time
parallelism = [job.actual_cpu_sec / (job.actual_wall_min * 60)
               for job in matching_jobs]
p95_parallel = np.percentile(parallelism, 95)
rec_cpus = max(1, int(np.ceil(p95_parallel)))
# Cap at requested (don't recommend more than they asked for)
rec_cpus = min(rec_cpus, requested_cpus)
```

**Wall time:**
```python
wall_times = [job.actual_wall_min for job in matching_jobs]
p95_wall = np.percentile(wall_times, 95)
rec_time_min = int(p95_wall * 1.25)
# Round up to nearest 15-minute increment
rec_time_min = math.ceil(rec_time_min / 15) * 15
# Never recommend below 15 minutes
rec_time_min = max(15, rec_time_min)
```

**GPU:**
```python
gpu_utils = [job.actual_gpu_pct for job in matching_jobs if job.actual_gpu_pct is not None]
if gpu_utils:
    avg_util = np.mean(gpu_utils)
    if avg_util < 10:
        # Suggest this job may not need a GPU
        rec_gpus = 0
        flag = "low_gpu_utilization"
    else:
        rec_gpus = requested_gpus  # Don't reduce GPU count, but flag waste
        if avg_util < 30:
            flag = "underutilized_gpu"
```

### 5.4 Confidence Scoring

Each recommendation carries a confidence score (0.0 to 1.0):

```python
def compute_confidence(matching_jobs, resource_dimension):
    n = len(matching_jobs)
    if n < 3:
        return 0.0  # No recommendation

    # Factor 1: Sample size (logarithmic scale)
    size_score = min(1.0, math.log(n + 1) / math.log(50))
    # 3 jobs -> 0.35, 10 jobs -> 0.59, 50+ jobs -> 1.0

    # Factor 2: Variance in actual usage (lower is better)
    cv = np.std(values) / np.mean(values) if np.mean(values) > 0 else 1.0
    variance_score = max(0.0, 1.0 - cv)
    # CV of 0 -> 1.0, CV of 0.5 -> 0.5, CV of 1.0+ -> 0.0

    # Factor 3: Recency (more recent jobs = higher confidence)
    most_recent = max(job.end_time for job in matching_jobs)
    days_ago = (now - most_recent).days
    recency_score = max(0.0, 1.0 - (days_ago / 90))
    # Today -> 1.0, 45 days -> 0.5, 90+ days -> 0.0

    # Weighted combination
    confidence = (0.4 * size_score +
                  0.4 * variance_score +
                  0.2 * recency_score)

    return round(confidence, 2)
```

**Thresholds (from taste package constraints):**

| Confidence threshold | Behavior                                     |
|----------------------|----------------------------------------------|
| `moderate` (default) | Recommend when confidence >= 0.3 (3+ jobs)   |
| `conservative`       | Recommend when confidence >= 0.5 (10+ jobs)  |
| `aggressive`         | Recommend when confidence >= 0.15, flag it    |

### 5.5 Recommendation Output

A complete recommendation looks like:

```json
{
  "fingerprint": "a1b2c3d4",
  "confidence": 0.72,
  "sample_size": 15,
  "sample_period_days": 42,
  "dimensions": {
    "memory": {
      "requested_mb": 131072,
      "recommended_mb": 32768,
      "p95_actual_mb": 27400,
      "headroom_factor": 0.15,
      "savings_pct": 75,
      "action": "reduce"
    },
    "time": {
      "requested_min": 480,
      "recommended_min": 135,
      "p95_actual_min": 108,
      "headroom_factor": 0.25,
      "savings_pct": 72,
      "action": "reduce"
    },
    "cpu": {
      "requested": 8,
      "recommended": 4,
      "p95_parallelism": 3.7,
      "action": "reduce"
    },
    "gpu": {
      "requested": 1,
      "recommended": 1,
      "avg_utilization_pct": 72,
      "action": "keep",
      "note": null
    }
  },
  "summary": "Based on your last 15 jobs matching 'train_model' on gpu partition: memory can drop from 128GB to 32GB (p95 peak was 27GB), time limit can drop from 8h to 2h15m (p95 runtime was 1h48m), and 4 CPU cores are sufficient (p95 parallelism was 3.7)."
}
```

---

## 6. Technology Choices

| Component       | Technology          | Rationale                                  |
|-----------------|---------------------|--------------------------------------------|
| slurp-collector | Bash + Python       | Bash wrapper for fail-safe exit 0. Python  |
|                 |                     | for structured JSON and tool classification.|
| slurp-ingest    | Python + cron       | Cron job every 60s. No daemon to babysit.  |
| slurp-brain     | Python (FastAPI)    | Recommendation engine + API server. FastAPI |
|                 |                     | is lightweight and async-ready.            |
| slurp-advisor   | Phase 1: Python CLI | Wrapper script, iterable.                  |
|                 | Phase 2: Lua        | Slurm's native job_submit Lua interface.   |
| slurp-dash      | Python (FastAPI)    | Server-rendered HTML + HTMX. No SPA.      |
|                 | + Jinja2 + HTMX     | No build step. One person can debug it.    |
| SPANK plugin    | C                   | Slurm requirement. Minimal code.           |
| Database        | PostgreSQL 15+      | Boring is good. JSONB for flexible fields. |
|                 |                     | Partitioning by month for job history.     |
| Cache           | Redis 7+            | Recommendation lookup in <10ms. Also used  |
|                 |                     | for user preferences and feature flags.    |
| AI/LLM          | Claude API          | Used ONLY for the explain endpoint and     |
|                 |                     | dashboard chat. Not in the critical path.  |
|                 |                     | Core recommendations are pure statistics.  |
| Queue           | Filesystem spool    | JSON files in /var/spool/slurp/outbox/.    |
|                 |                     | No message broker to operate. Files are    |
|                 |                     | atomic (write to .tmp, rename). Boring.    |
| Process manager | systemd             | For slurp-brain and slurp-dash daemons.    |
| Config          | TOML                | Single config file. Human-readable.        |
| Monitoring      | Prometheus metrics  | /metrics endpoint on slurp-brain. Standard.|
| Testing         | pytest              | Unit + integration tests.                  |
| Packaging       | RPM (for RHEL/Rocky)| FASRC runs RHEL-family. RPM fits.          |

### What we explicitly chose NOT to use

| Rejected option     | Why                                              |
|---------------------|--------------------------------------------------|
| Kafka / RabbitMQ    | Over-engineered for our throughput. Filesystem    |
|                     | spool handles thousands of jobs/day fine.         |
| Elasticsearch       | We need SQL aggregates, not full-text search.     |
|                     | PostgreSQL does everything we need.               |
| React / Vue SPA     | Build step complexity. HTMX does what we need.   |
| MongoDB             | Boring is good. PostgreSQL.                       |
| Custom ML model     | Percentile-based statistics with headroom is more |
|                     | explainable and more trustworthy than a black box.|
|                     | Claude API is used only for natural language,     |
|                     | never for resource quantity decisions.            |
| InfluxDB / TimescaleDB | Premature optimization. PostgreSQL with monthly |
|                     | partitioning handles our volume. Reassess at      |
|                     | 1M+ jobs/month.                                   |
| gRPC               | HTTP+JSON is debuggable with curl. We don't need  |
|                     | the performance of gRPC at our scale.             |

---

## 7. Directory Structure

```
slurp/
├── ARCHITECTURE.md              # This document
├── LICENSE
├── README.md
├── pyproject.toml               # Python project config (all Python components)
├── slurp.toml.example           # Example configuration file
│
├── src/
│   └── slurp/
│       ├── __init__.py
│       ├── config.py            # Load and validate slurp.toml
│       ├── fingerprint.py       # Job fingerprinting logic
│       ├── models.py            # Pydantic models (JobRecord, Recommendation, etc.)
│       │
│       ├── collector/           # slurp-collector: epilog data collection
│       │   ├── __init__.py
│       │   ├── cli.py           # Entry point for /opt/slurp/bin/slurp-collect
│       │   ├── sacct.py         # Parse sacct output
│       │   ├── tools.py         # Tool/language detection from all signals
│       │   └── emit.py          # Write JSON to spool directory
│       │
│       ├── ingest/              # slurp-ingest: spool -> PostgreSQL
│       │   ├── __init__.py
│       │   ├── cli.py           # Entry point for cron job
│       │   ├── validate.py      # Record validation and dedup
│       │   └── loader.py        # Batch insert into PostgreSQL
│       │
│       ├── brain/               # slurp-brain: recommendation engine + API
│       │   ├── __init__.py
│       │   ├── app.py           # FastAPI application
│       │   ├── recommend.py     # Core recommendation algorithm (Section 5)
│       │   ├── confidence.py    # Confidence scoring
│       │   ├── explain.py       # Claude API integration for explanations
│       │   ├── stats.py         # Cluster-wide aggregate statistics
│       │   ├── cache.py         # Redis read/write for recommendation cache
│       │   └── scheduler.py     # Periodic recommendation rebuild (APScheduler)
│       │
│       ├── advisor/             # slurp-advisor: pre-submit recommendation
│       │   ├── __init__.py
│       │   ├── cli.py           # `slurp submit` CLI entry point
│       │   ├── parse_sbatch.py  # Extract SBATCH directives from scripts
│       │   └── display.py       # Format recommendation for terminal output
│       │
│       ├── dash/                # slurp-dash: web dashboard
│       │   ├── __init__.py
│       │   ├── app.py           # FastAPI application
│       │   ├── auth.py          # FASRC auth proxy integration
│       │   ├── routes/
│       │   │   ├── __init__.py
│       │   │   ├── researcher.py  # Researcher-facing views
│       │   │   └── admin.py       # Admin-facing views
│       │   ├── templates/       # Jinja2 templates
│       │   │   ├── base.html
│       │   │   ├── researcher/
│       │   │   │   ├── dashboard.html
│       │   │   │   ├── job_detail.html
│       │   │   │   └── ask.html
│       │   │   └── admin/
│       │   │       ├── dashboard.html
│       │   │       ├── waste.html
│       │   │       └── tools.html
│       │   └── static/
│       │       ├── style.css
│       │       └── htmx.min.js
│       │
│       └── db/                  # slurp-store: database layer
│           ├── __init__.py
│           ├── connection.py    # PostgreSQL connection pool (asyncpg)
│           ├── queries.py       # SQL queries as constants
│           └── migrations/      # Schema migrations (alembic or plain SQL)
│               ├── 001_initial.sql
│               └── 002_add_indexes.sql
│
├── slurm/                       # Slurm integration files (deployed to /etc/slurm/)
│   ├── prolog.d/
│   │   └── 50-slurp.sh         # Prolog script
│   ├── epilog.d/
│   │   └── 50-slurp-collect.sh # Epilog script (calls slurp-collect)
│   ├── epilogslurmctld.d/
│   │   └── 50-slurp.sh         # EpilogSlurmctld script
│   ├── job_submit.lua           # Phase 2 Lua job_submit plugin
│   └── plugstack.conf.d/
│       └── slurp.conf           # SPANK plugin configuration
│
├── spank/                       # SPANK C plugin source
│   ├── slurp_spank.c
│   ├── Makefile
│   └── README.md
│
├── deploy/                      # Deployment configuration
│   ├── slurp-brain.service      # systemd unit file
│   ├── slurp-dash.service       # systemd unit file
│   ├── slurp-ingest.cron        # cron entry for ingest
│   ├── slurp.spec               # RPM spec file
│   └── ansible/                 # Ansible playbook for deployment
│       ├── playbook.yml
│       ├── roles/
│       │   ├── slurp-compute/   # Deploy to compute nodes
│       │   ├── slurp-service/   # Deploy brain + dash + ingest
│       │   └── slurp-db/        # PostgreSQL + Redis setup
│       └── inventory/
│           └── fasrc.yml
│
├── tests/
│   ├── conftest.py
│   ├── test_fingerprint.py
│   ├── test_collector/
│   │   ├── test_sacct.py
│   │   ├── test_tools.py
│   │   └── test_emit.py
│   ├── test_ingest/
│   │   ├── test_validate.py
│   │   └── test_loader.py
│   ├── test_brain/
│   │   ├── test_recommend.py
│   │   ├── test_confidence.py
│   │   └── test_cache.py
│   ├── test_advisor/
│   │   ├── test_parse_sbatch.py
│   │   └── test_display.py
│   └── fixtures/
│       ├── sacct_output.txt     # Real sacct output samples
│       ├── sample_jobs.json     # Test job records
│       └── sample_modules.txt   # Module list samples
│
├── scripts/                     # Development and operations scripts
│   ├── backfill.py              # Backfill historical data from sacct
│   ├── simulate.py              # Simulate recommendations on historical data
│   └── benchmark.py             # Benchmark advisor latency
│
└── docs/
    ├── deployment.md            # How to deploy on FASRC
    ├── configuration.md         # Configuration reference
    └── api.md                   # API endpoint documentation
```

---

## 8. Configuration

Single TOML file at `/etc/slurp/slurp.toml` (with `slurp.toml.example` in the
repo):

```toml
[general]
log_level = "info"
spool_dir = "/var/spool/slurp"

[database]
host = "slurp-db.rc.fas.harvard.edu"
port = 5432
database = "slurp"
user = "slurp"
# password from SLURP_DB_PASSWORD env var

[redis]
host = "localhost"
port = 6379
db = 0

[collector]
sacct_timeout_seconds = 3
proc_snapshot_max_bytes = 65536
enabled = true

[brain]
listen = "127.0.0.1:8420"
recommendation_refresh_minutes = 15
nightly_stats_hour = 3
headroom_memory = 0.15
headroom_time = 0.25
headroom_cpu = 0.0
confidence_threshold = "moderate"  # conservative, moderate, aggressive

[brain.claude]
# Used only for explain endpoint and dashboard chat
model = "claude-sonnet-4-20250514"
max_tokens = 1024
# API key from ANTHROPIC_API_KEY env var

[advisor]
timeout_ms = 100
fallback_message = ""  # Empty = silent when slurp-brain unreachable

[dash]
listen = "0.0.0.0:8421"
auth_header = "X-Remote-User"  # Set by FASRC auth proxy
admin_groups = ["rc_admin", "fas_it"]

[telemetry]
granularity = "per-user-private"  # aggregate-only, per-user-private, per-group-visible
```

---

## 9. Failure Modes and Recovery

Every component is designed to fail without affecting Slurm operations.

| Failure                      | Impact                  | Recovery                     |
|------------------------------|-------------------------|------------------------------|
| slurp-collect crashes        | One job's data lost     | Next job works fine. Log it. |
| slurp-ingest down            | Spool files accumulate  | Ingest catches up on restart.|
|                              |                         | Spool dir has 7-day backlog. |
| PostgreSQL down              | No new data ingested.   | Ingest retries. Brain serves |
|                              | Brain serves stale cache.| stale recommendations.      |
| Redis down                   | Advisor returns nothing | Jobs submit normally. No     |
|                              |                         | recommendation shown.        |
| slurp-brain down             | No new recommendations  | Cache persists in Redis.     |
|                              | computed                | Stale recs still served.     |
| Claude API down/slow         | Explain endpoint fails  | Return "explanation           |
|                              |                         | unavailable." Stats still ok.|
| SPANK plugin fails to load   | No library detection    | Other signals still work.    |
|                              |                         | Jobs unaffected.             |
| Network partition (compute   | Spool files stuck on    | Shared filesystem or rsync   |
| node isolated)               | compute node            | catches up when reconnected. |

**Key principle:** No single component failure affects job execution. The worst
case is degraded recommendations, never degraded compute.

---

## 10. Phased Rollout Plan

### Phase 0: Backfill and validate (Weeks 1-2)
- Deploy slurp-store (PostgreSQL)
- Run `backfill.py` to load 90 days of sacct history
- Validate fingerprinting and recommendation algorithm against historical data
- Run `simulate.py` to measure what recommendations _would_ have been given

### Phase 1: Passive collection (Weeks 3-4)
- Deploy slurp-collector (epilog script) to compute nodes
- Deploy slurp-ingest on service node
- Collect real data. Validate schema. Fix bugs.
- No user-facing components yet.

### Phase 2: Read-only advisor (Weeks 5-6)
- Deploy slurp-brain
- Deploy slurp-advisor as `slurp submit` wrapper (opt-in)
- Announce to early adopter group (10-20 researchers)
- Recommendations are displayed, never applied automatically.

### Phase 3: Dashboard (Weeks 7-8)
- Deploy slurp-dash
- Admin dashboard for RC staff
- Researcher dashboard behind FASRC auth

### Phase 4: Lua plugin (Weeks 9-10)
- Implement job_submit.lua plugin
- Recommendations shown as job comments (visible via `scontrol show job`)
- SPANK plugin for `--slurp-auto` and `--slurp-off` options

### Phase 5: Auto-adjust opt-in (Week 11+)
- Researchers can opt in to automatic resource adjustment
- Only active with `--slurp-auto` flag or per-user preference
- Requires high confidence threshold (conservative mode)
- Always shows what was changed in the job comment

---

## 11. Security and Privacy

**Data we collect:** Job metadata (from sacct, which is already visible to
admins), module loads (system-level), process names (system-level), environment
variable names (not values, except for CONDA_DEFAULT_ENV and VIRTUAL_ENV).

**Data we never collect:** File contents. Code. Research data. Home directory
listings. Command history. SSH keys. Environment variable values (except the
specific ones listed above).

**Access control:**
- Researchers see only their own data via the dashboard
- Admins see aggregate data and can see individual job metadata (which they
  already have access to via sacct)
- The Claude API receives only anonymized statistical summaries and the user's
  own data when they explicitly ask for an explanation
- slurp-brain runs as a dedicated service user (`slurp`) with minimal privileges
- Database credentials are from environment variables, never in config files

**Data retention:**
- Raw job records: 1 year, then aggregated and purged
- Recommendation cache: 90-day sliding window
- Aggregate statistics: indefinite (small, valuable)

---

## Next step

Initialize the repository structure and implement `slurp-collector` -- the
epilog script and its Python helper. This is the foundation: without data
collection, nothing else works. The backfill script (`scripts/backfill.py`)
runs in parallel so we have historical data to validate the recommendation
algorithm against.
