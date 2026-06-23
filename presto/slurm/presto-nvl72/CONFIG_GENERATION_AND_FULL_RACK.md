# Presto NVL72 Config Generation & Full-Rack (1 Coordinator + 72 Workers) Example

This doc explains exactly how the coordinator and worker configs in the
`presto/slurm/presto-nvl72/` toolkit are calculated, then walks through a full
GB300 NVL72 rack run (18 compute trays × 4 GPUs/tray = 72 workers + 1
coordinator) including the rendered `config.properties` files you would
actually see on disk.

---

## 1. Where the config pipeline lives

Two scripts do all the work:

| Script | Role |
|---|---|
| `presto/scripts/generate_presto_config.sh` | Top-level: collects host facts, writes `config.json`, runs `pbench genconfig`, applies GPU/CPU overrides, then duplicates the worker config N times (one per worker). |
| `presto/slurm/presto-nvl72/functions.sh` | At job start: calls `generate_configs` (a thin wrapper around the above), appends three JVM flags, then in `run_coordinator`/`run_worker` rewrites `discovery.uri` and the coordinator's `http-server.http.port` in place. |

The renderer itself is **pbench**, a small Go program at `presto/pbench/pbench`
(`pbench_linux_aarch64` and `pbench_linux_x86_64` ship in the same dir). It
expands Go templates in `presto/docker/config/template/` using values from
`config.json` (cluster topology) and `presto/docker/config/params.json`
(memory percentages).

Output ends up at `presto/docker/config/generated/<variant>/`, e.g.
`generated/gpu/etc_coordinator/`, `generated/gpu/etc_worker_<id>/`,
`generated/gpu/etc_common/`.

---

## 2. Step-by-step: how a config gets calculated

### Step 1 — Host fact collection (`generate_presto_config.sh`)

```bash
NPROC=$(nproc)                                   # logical CPUs on the host
RAM_GB=$(lsmem -b | awk '/Total online memory/ { print int($4 / (1024^3)) }')
```

Then the variant gate:

```bash
if [[ "${VARIANT_TYPE}" == "gpu" ]]; then
    VCPU_PER_WORKER=2     # GPU: 2 driver threads/worker (the rest go to other workers on the node)
else
    VCPU_PER_WORKER=${NPROC}
fi
```

For a GB300 NVL72 compute tray (2 Grace × 72 cores = **144 vCPUs**, ~960 GiB
LPDDR5X), pbench sees `NPROC=144`, `RAM_GB≈960`, `VCPU_PER_WORKER=2` (GPU).

### Step 2 — `config.json` (the topology that pbench renders against)

`generate_presto_config.sh` writes:

```json
{
    "cluster_size": "small",
    "coordinator_instance_type": "144-core CPU and 960GB RAM",
    "coordinator_instance_ebs_size": 50,
    "worker_instance_type": "144-core CPU and 960GB RAM",
    "worker_instance_ebs_size": 50,
    "number_of_workers": 72,
    "memory_per_node_gb": 960,
    "vcpu_per_worker": 2,
    "fragment_result_cache_enabled": true,
    "data_cache_enabled": true
}
```

`number_of_workers` = `NUM_WORKERS` exported by the slurm script (see step 7
below), which is `NUM_NODES * NUM_GPUS_PER_NODE`.

### Step 3 — `params.json` (memory math knobs, never edited per-run)

`presto/docker/config/params.json` is the cluster-wide memory budget recipe:

```json
{
  "sys_reserved_mem_percent": 0.05,
  "sys_reserved_mem_cap_gb": 2,
  "heap_size_percent_of_container_mem": 0.9,
  "headroom_percent_of_heap": 0.2,
  "query_max_total_mem_per_node_percent_of_heap": 0.8,
  "query_max_mem_per_node_percent_of_total": 0.9,
  "proxygen_mem_per_worker_gb": 0.125,
  "proxygen_mem_cap_gb": 2,
  "native_buffer_mem_percent": 0.05,
  "native_buffer_mem_cap_gb": 32,
  "native_query_mem_percent_of_sys_mem": 0.95,
  "join_max_bcast_size_percent_of_container_mem": 0.01,
  "memory_push_back_start_below_limit_gb": 5
}
```

These feed the `{{ .HeadroomGb }}`, `{{ .NativeQueryMemGb }}`,
`{{ .JavaQueryMaxMemPerNodeGb }}`, etc. placeholders in the templates.

### Step 4 — `pbench genconfig` renders the templates

```bash
${SCRIPT_DIR}/../pbench/pbench genconfig \
    -p params.json \
    -t template \
    generated/gpu
```

This produces a single `etc_coordinator/`, `etc_worker/`, `etc_common/` tree
with all `{{ … }}` placeholders substituted.

### Step 5 — Variant overrides are appended

```bash
OVERRIDES_DIR="${SCRIPT_DIR}/../docker/config/template/overrides/gpu"
for src in $(find "${OVERRIDES_DIR}" -type f); do
    cat "${src}" >> "${CONFIG_DIR}/${src#${OVERRIDES_DIR}/}"
done
```

For GPU this adds, on top of the rendered templates:

- coordinator `config_native.properties`: `cluster-tag=native-gpu`,
  `optimizer.joins-not-null-inference-strategy=USE_FUNCTION_METADATA`,
  `optimizer.default-filter-factor-enabled=true`
- worker `config_native.properties`: the entire `cudf.*` block
  (`cudf.enabled=true`, `cudf.exchange=false` (flipped to `true` in step 6 if
  multi-worker), `cudf.exchange.server.port=0000` (rewritten in step 6),
  `cudf.memory_resource=async`, `cudf.intra_node_exchange=true`,
  `cudf.partitioned_output_batch_rows=100000000`, etc.)
- coordinator + worker `catalog/hive.properties`: GPU-specific cudf reader
  flags.

### Step 6 — `duplicate_worker_configs <id>`, called once per worker

For each `worker_id` in `0..NUM_WORKERS-1`:

```bash
cp -r generated/gpu/etc_worker generated/gpu/etc_worker_<id>

# Stagger HTTP ports so each worker on the same node has a unique listener.
http_port=10<id>0       # 10000, 10010, 10020, ...
exch_port=10<id>3       # 10003, 10013, 10023, ...   (cudf exchange = http+3, hardcoded)

# Multi-worker tweaks:
if NUM_WORKERS > 1:
    sed -i "s+single-node-execution-enabled.*+single-node-execution-enabled=false+" coord_native worker_native
    sed -i "s+cudf.exchange=false+cudf.exchange=true+" worker_native

# Per-worker writes:
sed -i "s+http-server.http.port.*+http-server.http.port=${http_port}+"     worker_native
sed -i "s+cudf.exchange.server.port=.*+cudf.exchange.server.port=${exch_port}+" worker_native
sed -i "s+node.id.*+node.id=worker_${worker_id}+"                          worker_node
```

Result: `etc_worker_0/, etc_worker_1/, …, etc_worker_71/` — identical except
for `node.id`, `http-server.http.port`, and `cudf.exchange.server.port`.

### Step 7 — `functions.sh:generate_configs` appends JVM flags

```bash
echo "--add-modules=java.management,jdk.management" >> etc_common/jvm.config
echo "-Dcom.sun.management.jmxremote=false"          >> etc_common/jvm.config
echo "-XX:-UseContainerSupport"                       >> etc_common/jvm.config
```

`UseContainerSupport=false` is the important one: it tells the JVM to ignore
cgroup memory limits and trust the heap sizes pbench computed from
`memory_per_node_gb`.

### Step 8 — `run_coordinator` / `run_worker` final rewrite (port + discovery)

Right before `srun --container-image=…`:

```bash
# Coordinator
sed -i "s+discovery.uri.*+discovery.uri=http://${COORD}:${PORT}+"          etc_coordinator/config_native.properties
sed -i "s+http-server.http.port=.*+http-server.http.port=${PORT}+"          etc_coordinator/config_native.properties

# Each worker
sed -i "s+discovery.uri.*+discovery.uri=http://${COORD}:${PORT}+"          etc_worker_<id>/config_native.properties
```

`COORD` = first hostname in `$SLURM_JOB_NODELIST`. `PORT` = 9200 (overrides
the upstream default 8080 — set in `run-presto-benchmarks.slurm:55`).

Workers' own `http-server.http.port` is **not** rewritten here — they keep the
10000-range port from step 6 because the cudf exchange server is hard-coded
to listen on `http_port + 3`, and that needs to be unique per worker on a
node.

### Step 9 — Validation

`validate_config_directory` checks that `etc_common/jvm.config`,
`etc_common/log.properties`, `etc_coordinator/config_native.properties`,
`etc_coordinator/node.properties`, `etc_worker/config_native.properties`, and
`etc_worker/node.properties` all exist. If any are missing the job aborts.

---

## 3. How many coordinators & workers in this setup

The arithmetic comes from `run-presto-benchmarks.slurm`:

```bash
export COORD=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n 1)
export NUM_WORKERS=$((NUM_NODES * NUM_GPUS_PER_NODE))
```

- **Coordinator: always 1.** Started by `run_coordinator` on the first node
  (`-w $COORD`). Listens on port 9200. Coexists with worker processes on that
  same node — both `srun` calls use `--overlap`.
- **Workers: `NUM_NODES × NUM_GPUS_PER_NODE`.**
  - `NUM_GPUS_PER_NODE` defaults to **4** in `launch-run.sh` (correct for
    both GB200 and GB300 NVL72 — 4 Blackwell GPUs per compute tray).
  - `NUM_NODES` is whatever you pass to `-n`.
- **Single-node mode:** if `NUM_WORKERS == 1` the slurm script flips
  `SINGLE_NODE_EXECUTION=true` and the multi-worker sed (step 6) is skipped —
  `single-node-execution-enabled` stays `true`, `cudf.exchange` stays `false`.

| Run | Coordinator | Workers | Notes |
|---|---|---|---|
| `-n 1` (debug) | 1 | 4 | Coordinator + 4 workers on one tray. |
| `-n 8 -s 3000` (default sweep) | 1 | 32 | 1 coord + 32 workers across 8 trays. |
| `-n 18` (full GB300 NVL72 rack) | 1 | **72** | One Presto process per GPU. |

---

## 4. Full-rack example: 1 coordinator + 72 workers on GB300 NVL72

A GB300 NVL72 rack has 18 Grace-Blackwell compute trays. Each tray = 2 Grace
CPUs × 2 Blackwell B300 GPUs per CPU = 4 GPUs/tray = 144 vCPUs/tray. The rack
total is 72 GPUs, all NVLink-connected.

### 4.1 Submit the run

Assuming `.sqsh` images already pulled into `${IMAGE_DIR}` and the
SF=10000 metastore snapshot already published:

```bash
cd presto/slurm/presto-nvl72

./launch-run.sh \
    -n 18 -s 10000 -i 2 \
    -w presto-native-worker-gpu-<tag> \
    -c presto-coordinator-<tag> \
    -o /scratch/$USER/results/full-rack-sf10k
```

What the slurm job will compute:

```
NUM_NODES         = 18
NUM_GPUS_PER_NODE = 4
NUM_WORKERS       = 72
COORD             = <first hostname in $SLURM_JOB_NODELIST>
PORT              = 9200
SINGLE_NODE_EXECUTION = false
```

Containers spawned (one `srun --overlap` per process):

```
node-00  ──▶ coordinator   (port 9200)
         ├─▶ worker-0  (CUDA_VISIBLE_DEVICES=0, NUMA 0, http=10000, cudf-exch=10003)
         ├─▶ worker-1  (CUDA_VISIBLE_DEVICES=1, NUMA 0, http=10010, cudf-exch=10013)
         ├─▶ worker-2  (CUDA_VISIBLE_DEVICES=2, NUMA 1, http=10020, cudf-exch=10023)
         └─▶ worker-3  (CUDA_VISIBLE_DEVICES=3, NUMA 1, http=10030, cudf-exch=10033)
node-01  ─┬─▶ worker-4  (..., http=10040, cudf-exch=10043)
          ├─▶ worker-5  (..., http=10050, cudf-exch=10053)
          ├─▶ worker-6  (..., http=10060, cudf-exch=10063)
          └─▶ worker-7  (..., http=10070, cudf-exch=10073)
   ⋮
node-17  ─┬─▶ worker-68 (..., http=10680, cudf-exch=10683)
          ├─▶ worker-69 (..., http=10690, cudf-exch=10693)
          ├─▶ worker-70 (..., http=10700, cudf-exch=10703)
          └─▶ worker-71 (..., http=10710, cudf-exch=10713)
```

NUMA pairing rule: `numa_node = gpu_id / 2` (GPUs 0,1 → Grace 0 / cores 0–71;
GPUs 2,3 → Grace 1 / cores 72–143). Each worker is launched under
`numactl --cpubind=$numa_node --membind=$numa_node /usr/bin/presto_server`.

### 4.2 What the rendered coordinator `config.properties` looks like

After all 9 pipeline steps, `presto/docker/config/generated/gpu/etc_coordinator/config_native.properties`
on a 18-node / 72-worker / 960 GiB-per-node run is approximately:

```properties
# ===== from template/etc_coordinator/config_native.properties =====
coordinator=true
node-scheduler.include-coordinator=false

# Step 8 rewrite: was 8080, now $PORT=9200
http-server.http.port=9200

discovery-server.enabled=true
# Step 8 rewrite: was http://presto-coordinator:8080
discovery.uri=http://node-00:9200

presto.version=testversion

log.max-history=30
log.max-size=104857600B

# pbench-templated from params.json:
#   headroom = heap * headroom_percent_of_heap (0.2)
#   heap     = container_mem * heap_size_percent_of_container_mem (0.9)
# 960 GB * 0.9 * 0.2 ≈ 173
memory.heap-headroom-per-node=173GB

node-scheduler.max-pending-splits-per-task=2000
node-scheduler.max-splits-per-node=2000

optimizer.exploit-constraints=true
optimizer.in-predicates-as-inner-joins-enabled=true
optimizer.partial-aggregation-strategy=automatic
optimizer.prefer-partial-aggregation=true
optimizer.default-join-selectivity-coefficient=0.1
optimizer.infer-inequality-predicates=true
optimizer.handle-complex-equi-joins=true
optimizer.generate-domain-filters=true
# join_max_bcast_size_percent_of_container_mem (0.01) * 960 GB * 1024 ≈ 9830 MB
join-max-broadcast-table-size=9830MB
join-distribution-type=AUTOMATIC

query.client.timeout=30m
query.execution-policy=phased
query.low-memory-killer.policy=total-reservation-on-blocked-nodes
query.max-execution-time=60m
query.max-history=1000

# query_max_total_mem_per_node_percent_of_heap (0.8) * heap (864) ≈ 691 GB
query.max-total-memory-per-node=691GB
# = JavaQueryMaxTotalMemPerNodeGb * NumberOfWorkers = 691 * 72
query.max-total-memory=49752GB

# query_max_mem_per_node_percent_of_total (0.9) * 691 ≈ 622 GB
query.max-memory-per-node=622GB
query.max-memory=44784GB

query.max-stage-count=1300
query.min-expire-age=120.00m
query.min-schedule-split-batch-size=2000
query.stage-count-warning-threshold=150
query.max-length=2000000

experimental.enable-dynamic-filtering=false
experimental.max-revocable-memory-per-node=50GB
experimental.max-spill-per-node=50GB
experimental.optimized-repartitioning=true
experimental.pushdown-dereference-enabled=true
experimental.pushdown-subfields-enabled=true
experimental.query-max-spill-per-node=50GB
experimental.reserved-pool-enabled=false
experimental.spiller-max-used-space-threshold=0.7
experimental.spiller-spill-path=/tmp

query-manager.required-workers=1
query-manager.required-workers-max-wait=10s

native-execution-enabled=true
optimizer.optimize-hash-generation=false
regex-library=RE2J
use-alternative-function-signatures=true

# Step 6 rewrite (NUM_WORKERS=72 > 1): was true
single-node-execution-enabled=false

# ===== appended in step 5 from overrides/gpu/etc_coordinator/config_native.properties =====
optimizer.joins-not-null-inference-strategy=USE_FUNCTION_METADATA
optimizer.default-filter-factor-enabled=true
cluster-tag=native-gpu
```

Coordinator `node.properties`:

```properties
node.id=coordinator
node.environment=test
node.location=test-location
node.data-dir=/var/lib/presto/data
```

> The exact GB figures (173, 691, 622, …) are approximate — pbench computes
> them from `RAM_GB` returned by `lsmem` on the actual compute node, which
> may differ slightly from the nominal 960 GB after firmware reservations.

### 4.3 What worker_0's rendered `config.properties` looks like

`presto/docker/config/generated/gpu/etc_worker_0/config_native.properties`:

```properties
# ===== from template/etc_worker/config_native.properties =====
coordinator=false

# Step 6 rewrite: per-worker port — worker_0 -> 10000
http-server.http.port=10000

# Step 8 rewrite: workers always point at the coordinator on $PORT (9200)
discovery.uri=http://node-00:9200

presto.version=testversion

# pbench-templated from params.json + RAM_GB=960:
#   NativeSystemMemGb = container_mem - sys_reserved (capped 2GB) ≈ 958
system-memory-gb=958
#   NativeQueryMemGb  = NativeSystemMemGb * native_query_mem_percent_of_sys_mem (0.95) ≈ 910
query-memory-gb=910
query.max-memory-per-node=910GB

memory-arbitrator-kind=SHARED

# vcpu_per_worker (GPU default = 2)
task.max-drivers-per-task=2

runtime-metrics-collection-enabled=true
system-mem-pushback-enabled=true
# = ContainerMemoryGb (960) - memory_push_back_start_below_limit_gb (5)
system-mem-limit-gb=955
system-mem-shrink-gb=20

# Step 6 rewrite (NUM_WORKERS=72 > 1): was true
single-node-execution-enabled=false

async-data-cache-enabled=false

# ===== appended in step 5 from overrides/gpu/etc_worker/config_native.properties =====
cudf.enabled=true
# Step 6 rewrite (NUM_WORKERS=72 > 1): was false
cudf.exchange=true
# Step 6 rewrite: per-worker exchange port — worker_0 -> 10003
cudf.exchange.server.port=10003
cudf.memory_resource=async
cudf.jit_expression_enabled=false
cudf.intra_node_exchange=true
cudf.partitioned_output_batch_rows=100000000
cudf.concat_optimization_enabled=true
cudf.batch_size_min_threshold=100000000
```

worker_0 `node.properties`:

```properties
node.id=worker_0
node.environment=test
node.location=test-location
node.data-dir=/var/lib/presto/data
```

### 4.4 What changes between worker_0 and worker_71

Only three lines differ between any two worker config trees. For
**worker_71** (the last worker, on node-17 GPU 3):

`etc_worker_71/config_native.properties` diff vs. worker_0:

```diff
-http-server.http.port=10000
+http-server.http.port=10710
-cudf.exchange.server.port=10003
+cudf.exchange.server.port=10713
```

`etc_worker_71/node.properties` diff:

```diff
-node.id=worker_0
+node.id=worker_71
```

Everything else (`discovery.uri=http://node-00:9200`, all memory limits, all
`cudf.*` flags, `single-node-execution-enabled=false`) is identical across all
72 workers because the host hardware is identical and they all point at the
same coordinator.

### 4.5 What goes on the wire

For a TPC-H query on this 72-worker cluster:

- **Plan / metadata** flows over HTTP between the coordinator (`node-00:9200`)
  and each worker on its `10000`/`10010`/`10020`/…/`10710` HTTP port.
- **Shuffle data** for the GPU exchange flows over UCX on each worker's
  `cudf.exchange.server.port` (`10003`, `10013`, …, `10713`). Inside a node,
  UCX uses NVLink-C2C / NVSwitch (the `cuda_ipc` and `cuda_copy` transports).
  Across nodes it uses the bond defined by `UCX_NET_DEVICES=bond0`
  (`UCX_TLS=^ib,ud:aux,sm` excludes raw IB/UD because CoreWeave's NVL72
  network does the right thing over the bond).
- The 90-second `INTER_RUN_SLEEP` in `run-sweep.sh` exists because these UCX
  ports stay in TIME_WAIT for ~minute after a job tears down; reusing the
  same nodes immediately collides on `10003`, `10013`, …

### 4.6 Web UI

After submission `launch-run.sh` waits for SLURM to allocate, resolves the
first node's IP, and prints:

```
Run this command on a machine to get access to the webUI:
    ssh -N -L 9200:<coord-ip>:9200 <jump-host>
The UI will be available at http://localhost:9200
```

In the UI you should see **72 active workers**, all listed under their
`node.id=worker_0..worker_71`, all with `discovery.uri=http://node-00:9200`,
all reporting `query-memory-gb=910` (or whatever pbench computed from your
real `RAM_GB`).

---

## 5. Summary

- `pbench genconfig` renders templates against a `config.json` (topology,
  filled in by `generate_presto_config.sh`) plus `params.json` (memory
  ratios, fixed cluster-wide).
- For GPU runs, `template/overrides/gpu/` is appended on top of the rendered
  output to add `cudf.*` knobs and the GPU optimizer hints.
- The single `etc_worker/` tree is then duplicated into
  `etc_worker_<id>/` once per worker, with three per-worker rewrites:
  `node.id`, `http-server.http.port = 10<id>0`, and
  `cudf.exchange.server.port = 10<id>3`. Multi-worker runs additionally flip
  `single-node-execution-enabled=false` and `cudf.exchange=true`.
- `functions.sh` then appends 3 JVM flags and rewrites `discovery.uri` to
  `http://<COORD>:$PORT` and the coordinator's listen port to `$PORT=9200`.
- The cluster size is `1 coordinator + (NUM_NODES × NUM_GPUS_PER_NODE) workers`.
- A full GB300 NVL72 rack run is `-n 18` → 1 coord + 72 workers, with worker
  HTTP ports `10000..10710` and cuDF exchange ports `10003..10713`.
