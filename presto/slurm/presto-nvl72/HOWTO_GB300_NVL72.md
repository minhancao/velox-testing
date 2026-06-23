# Running a Prestissimo (Presto C++) Cluster on NVIDIA GB300 NVL72

This doc explains how the `presto/slurm/presto-nvl72/` toolkit works end-to-end and
how to run a GPU-accelerated Prestissimo cluster on a GB300 NVL72 SLURM cluster.

The scripts here were written for GB200 NVL72 (CoreWeave), but GB300 NVL72 has the
same compute-tray topology (2 Grace CPUs × 2 Blackwell GPUs per CPU = 4 GPUs/node,
2 NUMA domains, NVLink-C2C between Grace and Blackwell), so the launcher works on
GB300 with no code changes.

---

## 1. What this directory contains

| File | Role |
|---|---|
| `defaults.env` | Path/env defaults (DATA, IMAGE_DIR, RESULTS_BASE, shared metastore knobs). Sourced by every launcher. |
| `pull_ghcr_image.sh` | Imports a `ghcr.io/...` image as a `.sqsh` file via enroot, on a compute node. |
| `enroot-decompress.sh` | Auto-detects the right decompressor (gzip/zstd) for the enroot import. |
| `launch-gen-data.sh` + `gen-tpch-data.slurm` | Submit a job that runs `tpchgen-cli` to produce TPC-H parquet data. |
| `launch-analyze-tables.sh` + `run-analyze-tables.slurm` + `run-analyze-tables.sh` | Submit a job that registers tables in the Hive metastore and runs `ANALYZE TABLE`. |
| `launch-run.sh` + `run-presto-benchmarks.slurm` + `run-presto-benchmarks.sh` | Submit a benchmark job: start coordinator + workers, run TPC-H queries, collect results. |
| `functions.sh` | All the heavy lifting: `setup`, `run_coordinator`, `run_worker`, `run_queries`, metastore publish/consume, nsys handshake, results collection, metadata injection. |
| `run-sweep.sh` | Loops over (node count × scale factor) combinations and uploads results via `post_results.py`. |
| `run_interactive.sh` | Drops you into a shell inside a worker container on a compute node — useful for poking. |
| `worker.env` | Sourced inside each worker before `presto_server` starts (default sets `KVIKIO_TASK_SIZE=16MiB`, `KVIKIO_NTHREADS=16`). |
| `profiler_functions.sh` | Hooks used by `run_benchmark.sh` to issue per-query nsys start/stop tokens. |
| `echo_helpers.sh` | Tiny logging helpers. |

---

## 2. How a benchmark run actually executes

```
launch-run.sh
   │  parses flags, validates images exist, exports env via sbatch --export
   ▼
sbatch run-presto-benchmarks.slurm   ← #SBATCH directives: time=03:00, ntasks/node=1,
   │                                    cpus/task=144, mem=0, --exclusive
   │  computes COORD = first hostname; sets UCX_*, PORT=9200, CUDF_LIB; sources defaults.env
   ▼
run-presto-benchmarks.sh
   │  setup           ← validates env, populates .hive_metastore from shared snapshot,
   │                    runs generate_presto_config.sh → CONFIGS = …/generated/$VARIANT_TYPE
   │  run_coordinator ← srun -w $COORD with --container-image=<coord>.sqsh, launches
   │                    /opt/presto-server/bin/launcher run in background; waits for JVM PID
   │  wait_until_coordinator_is_running   (polls /v1/info/state until "ACTIVE")
   │  for each node × gpu_id in [0..NUM_GPUS_PER_NODE):
   │      run_worker  ← srun -N1 -w <node> with worker .sqsh; binds NUMA = gpu_id/2,
   │                    sets CUDA_VISIBLE_DEVICES=<gpu_id>, KVIKIO_COMPAT_MODE on/off,
   │                    optional `nsys launch`, then runs /usr/bin/presto_server
   │  wait_for_workers_to_register N      (polls /v1/node)
   │  run_queries    ← cli container runs presto/scripts/run_benchmark.sh (pytest under the hood)
   │  collect_results, wait_for_nsys_report_generation
   ▼
inject_benchmark_metadata (EXIT trap)
   adds context block (kind, timestamp, n_workers, gpu_name, image_digest, …) into
   result_dir/benchmark_result.json before the launcher copies result_dir → -o path.
```

### Container topology per node (GB300 NVL72: 4 GPUs/node)

```
node-N
 ├── worker-0  (CUDA_VISIBLE_DEVICES=0, NUMA 0, cores 0–71,    Grace 0)
 ├── worker-1  (CUDA_VISIBLE_DEVICES=1, NUMA 0, cores 0–71,    Grace 0)
 ├── worker-2  (CUDA_VISIBLE_DEVICES=2, NUMA 1, cores 72–143,  Grace 1)
 └── worker-3  (CUDA_VISIBLE_DEVICES=3, NUMA 1, cores 72–143,  Grace 1)
```

Pinning happens in `functions.sh:run_worker` via:
- `numactl --cpubind=$numa_node --membind=$numa_node /usr/bin/presto_server …`
- `numa_node = gpu_id / 2` (GPUs 0,1 → NUMA 0; GPUs 2,3 → NUMA 1)

Each worker pairs with the Grace CPU its GPU is connected to over NVLink-C2C. This
is identical between GB200 and GB300 NVL72.

### Coordinator vs. worker container behavior

- **Coordinator** runs the JVM Presto server (Java 17). It owns the Hive metastore
  directory (bind-mounted at `/var/lib/presto/data/hive/metastore`) and a writable
  `/var/lib/presto/data` so the launcher can drop a PID file. Started as a
  background `srun` step (`&`), polled via the REST endpoint `/v1/info/state`.
- **Worker** runs `/usr/bin/presto_server` (Velox C++). It bind-mounts:
  - host driver libs `libcuda.so.580.105.08` and `libnvidia-ml.so.580.105.08` over
    the in-image CUDA compat library — required for `cudaMallocAsync` to work
    against the actual host driver.
  - GPUDirect Storage devices (`/dev/nvidia-fs*` + `/etc/cufile.json`) when GDS is
    enabled (the default).
  - The TPC-H parquet tree at `/var/lib/presto/data/hive/data/user_data` (read).
  - The shared `.hive_metastore` (read).
  - The repo at `/workspace`.
- **CLI** uses the same coordinator image but drives `run_benchmark.sh -b tpch …`
  via pytest. It blocks the SLURM step (foreground), so finishing the CLI ends
  the job and the background coordinator/workers tear down with it.

### Hive metastore sharing

`launch-analyze-tables.sh` is one-time per (image version, scale factor):
- Runs `ANALYZE TABLE` for every TPC-H table at `tpchsf<SF>` (cudf temporarily
  disabled in worker config because ANALYZE isn't supported on GPU).
- Atomically publishes `.hive_metastore/tpchsf<SF>` →
  `$HIVE_METASTORE_SHARED_ROOT/$HIVE_METASTORE_VERSION/tpchsf<SF>` via
  `mv -T` of a staging dir; concurrent jobs race harmlessly, the loser just
  discards its staging copy.

`launch-run.sh` consumes that snapshot:
- If the local `.hive_metastore/tpchsf<SF>` is missing and
  `HIVE_METASTORE_VERSION` is set, `setup` rsyncs from the shared slot.
- If neither local nor shared is available, the job fails fast with a message
  pointing at `launch-analyze-tables.sh`.

Bump `HIVE_METASTORE_VERSION` (in `defaults.env` or your shell) whenever the
worker image or parquet encoding changes — stale snapshots will silently mismatch.

### Profiling with nsys

`-p` profiles a single worker (selected by `--nsys-worker-id`, default 0). The
worker container starts `presto_server` under `nsys launch`, then a background
subshell coordinates per-query `nsys start`/`stop` with the cli container via
token files in `/var/log/nsys` (mounted into both):

```
cli                          worker
 │                            │
 │  start query Qn            │
 │  touch .nsys_start_…_Qn  ──▶ poll
 │                              nsys start -o nsys_worker_w<id>_Qn -f true
 │                              touch .nsys_started_…_Qn
 ◀── poll                      │
 │  query runs                  │
 │  touch .nsys_stop_…_Qn   ──▶ poll
 │                              nsys stop
 │  next query                  │
```

After pytest exits, `wait_for_nsys_report_generation` polls each `.nsys-rep`
size for 3 consecutive 5-second cycles of stability before letting SLURM tear
down the container — otherwise the daemon's async report write gets truncated.

The worker image must have `nsys` on `PATH`. The recommended pattern in the
image build:

```bash
ln -sf /opt/nvidia/nsight-systems-cli/<version>/bin/nsys /usr/local/bin/nsys
```

### UCX / network

Cross-worker shuffles use UCX. The slurm script sets:

```
UCX_TLS=^ib,ud:aux,sm
UCX_NET_DEVICES=bond0
UCX_RNDV_PIPELINE_ERROR_HANDLING=y
UCX_TCP_KEEPINTVL=1ms
UCX_KEEPALIVE_INTERVAL=1ms
```

`bond0` is the standard CoreWeave NVL72 high-speed bond. If your GB300 cluster
uses a different interface (`bond1`, `eth0`, `enp…`), override `UCX_NET_DEVICES`
either in `run-presto-benchmarks.slurm` or by exporting it before
`launch-run.sh`.

The cudf-exchange listening sockets are deterministic: `http_port + 3` per
worker (10003, 10013, …), which is why `run-sweep.sh` sleeps 90 s between runs
that target the same nodes — the previous job's TIME_WAIT must clear.

---

## 3. Running on GB300 NVL72 — quick start

Assumes you are on a SLURM head node with `sbatch`/`scontrol`/`srun` and that
`pyxis`/`enroot` are configured for ghcr.io pulls.

### 3.1 Set your workspace and clone the repo

```bash
# velox-testing expects sibling checkouts (../velox, ../presto) but the slurm
# launcher only needs velox-testing itself.
mkdir -p ~/work && cd ~/work
git clone https://github.com/rapidsai/velox-testing.git
cd velox-testing/presto/slurm/presto-nvl72
```

### 3.2 (Optional) override path defaults

Defaults in `defaults.env` write to `/scratch/$USER/...`. Override in your shell
before running anything:

```bash
export DATA=/scratch/$USER/tpch-rs-float-no-delta            # parquet root
export IMAGE_DIR=/scratch/$USER/images/presto                # .sqsh storage
export HIVE_METASTORE_SHARED_ROOT=/scratch/$USER/shared_hive_metadata
# Bump if you switch to a worker image with different parquet expectations:
export HIVE_METASTORE_VERSION=HIVE-METASTORE-20260419-no-delta
```

### 3.3 Pull container images

`.sqsh` files must exist before any benchmark/analyze job (`functions.sh`
checks `${IMAGE_DIR}/<name>.sqsh` and bails if missing).

```bash
# Coordinator (JVM Presto)
./pull_ghcr_image.sh ghcr.io/rapidsai/velox-testing-images:<coord-tag>
# Worker (Prestissimo + Velox + cuDF, GPU)
./pull_ghcr_image.sh ghcr.io/rapidsai/velox-testing-images:<worker-tag>
# Data generator (only needed once per cluster)
./pull_ghcr_image.sh ghcr.io/rapidsai/velox-testing-images:tpchgen-cli
```

These produce e.g. `${IMAGE_DIR}/presto-coordinator-<tag>.sqsh`. The names you
pass to `-w`/`-c` later are the basenames without `.sqsh`.

### 3.4 Generate TPC-H data (once per scale factor)

```bash
./launch-gen-data.sh -s 3000 -o /scratch/$USER/tpch-rs-float-no-delta/scale-3000
```

The script blocks until SLURM finishes the job, then dumps `*.out` to your
terminal. The output layout matches what `setup_benchmark_tables.sh` expects.

### 3.5 Analyze tables (once per scale factor + image version)

```bash
./launch-analyze-tables.sh \
    -s 3000 -n 8 \
    -w presto-native-worker-gpu-<tag> \
    -c presto-coordinator-<tag>
```

This stands up a full cluster, runs `ANALYZE TABLE` (with cudf disabled), and
publishes the result to `$HIVE_METASTORE_SHARED_ROOT/$HIVE_METASTORE_VERSION/`
if that slot is empty.

### 3.6 Run the benchmark

```bash
./launch-run.sh \
    -n 8 -s 3000 -i 2 \
    -w presto-native-worker-gpu-<tag> \
    -c presto-coordinator-<tag>
```

Default GPUs/node is 4, which matches GB300 NVL72 — leave `-g` alone unless
you're intentionally undersubscribing.

The launcher waits for nodes to be allocated, then prints an SSH port-forward
command for the Web UI:

```
ssh -N -L 9200:<COORDINATOR_IP>:9200 <jump-host>
```

The UI is then reachable at `http://localhost:9200`. The launcher then blocks
on `squeue` until the job ends, and prints the cli summary + the location of
`result_dir/`.

### 3.7 Useful flags

| Flag | Effect |
|---|---|
| `-q 5,9,18` | Run only these queries (default: all 22). |
| `-i N` | Iterations per query (default 2). |
| `--disable-gds` | Use POSIX I/O (`KVIKIO_COMPAT_MODE=ON`) instead of GDS. |
| `-p` + `--nsys-worker-id 2` | Capture nsys reports per query for one worker. |
| `-m` | Pull per-query stats from the coordinator REST API into `result_dir/metrics/`. |
| `-o /path/to/results` | Copy `result_dir/` out at job end. |
| `--cpu` | Forces `-g 1` and `--no-numa` (CPU-only run on the same image). |
| `--worker-env-file path` | Override `worker.env` (kvikio knobs etc.). |

### 3.8 Sweep (multiple SF × node-count combos)

```bash
./run-sweep.sh \
    --sku-name raplab-gb300-nvl72 \
    --storage-configuration-name <storage-config-name> \
    --velox-branch <branch> --presto-branch <branch> \
    --velox-repo <url>      --presto-repo <url> \
    -n "8 4" -s "3000 10000" -i 3
```

Posts results via `benchmark_reporting_tools/post_results.py` after every run
and sleeps 90 s between runs to let UCX ports drain.

---

## 4. GB200 → GB300 considerations

The launcher does no GB200-specific topology assumptions beyond "4 GPUs per
node, 2 NUMA domains, GPUs 0–1 on NUMA 0 / GPUs 2–3 on NUMA 1." That's also
true on GB300 NVL72, so the existing scripts run as-is. Things to double-check
for your specific GB300 cluster:

1. **Driver version in the bind-mount.** `functions.sh:run_worker` hardcodes:
   ```
   /usr/lib/aarch64-linux-gnu/libcuda.so.580.105.08
   /usr/lib/aarch64-linux-gnu/libnvidia-ml.so.580.105.08
   ```
   GB300 systems often ship a newer driver (e.g. 585.x). Update those two paths
   to whatever `ls /usr/lib/aarch64-linux-gnu/libcuda.so.*` shows on the
   compute node, otherwise the worker fails to find a libcuda.

2. **Network interface.** `UCX_NET_DEVICES=bond0` in
   `run-presto-benchmarks.slurm` matches CoreWeave's bonded RoCE setup. If the
   GB300 cluster uses a different interface name, edit that line or export
   `UCX_NET_DEVICES=<iface>` before submitting.

3. **`cpus-per-task=144`.** GB200 compute tray = 72 cores per Grace × 2 = 144.
   GB300 compute tray is the same. Leave it alone unless your scheduler
   complains.

4. **Image build target.** Make sure the worker image is built with the right
   CUDA arch: GB300 Blackwell Ultra is `sm_103a` (Blackwell B300). If you're
   reusing a GB200 image built only for `sm_100a`, kernels may JIT or fail.

5. **GDS.** `/etc/cufile.json` must exist on the host (the script bind-mounts
   it read-only when `--disable-gds` is not set). If your GB300 cluster doesn't
   ship one, install a sane default or run with `--disable-gds`.

6. **`HIVE_METASTORE_VERSION`.** Default points at a CoreWeave-published
   snapshot. On a fresh GB300 cluster you'll either need to publish your own
   (run `launch-analyze-tables.sh` once with that version exported) or `unset
   HIVE_METASTORE_VERSION` to fall back to per-clone analyze.

---

## 5. Monitoring & troubleshooting

```bash
# Job state
squeue -u $USER

# Live logs (run from the presto-nvl72 directory)
tail -f logs/coord.log         # coordinator JVM stdout/stderr
tail -f logs/worker_*.log      # one per worker
tail -f logs/cli.log           # pytest / run_benchmark output
tail -f logs/presto-tpch-run_*.out
```

| Symptom | Where to look |
|---|---|
| Coordinator never goes ACTIVE | `logs/coord.log`, then check `discovery.uri` and `http-server.http.port` in the rendered config under `presto/docker/config/generated/$VARIANT_TYPE/etc_coordinator/`. |
| Workers don't register | `logs/worker_*.log` (libcuda mismatch, NUMA failure, missing GDS device). |
| Image not found | Re-run `pull_ghcr_image.sh ghcr.io/...:<tag>`. Confirm `${IMAGE_DIR}/<name>.sqsh` exists. |
| `Schema for SF X is not present` | Either the shared snapshot is missing or `HIVE_METASTORE_VERSION` is wrong. Run `launch-analyze-tables.sh` or unset that var. |
| Port collision on rerun | Wait the 90 s `INTER_RUN_SLEEP` (sweep does this for you). |
| nsys reports look truncated | Confirm `nsys` is on PATH inside the worker image; check `wait_for_nsys_report_generation` output in the slurm `.out` file. |

Use `./run_interactive.sh` to drop into the worker container on a compute node
for ad-hoc debugging (driver libs, NUMA, GDS device visibility).
