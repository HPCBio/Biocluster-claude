---
name: igb-workflows
description: "Nextflow and Apptainer on IGB Biocluster 4, HPCBio build — the nextflow/*-hpcbio modules and their CephFS hang workaround, the shared HPCBio image cache, running nf-core pipelines on the private hpcbio/hpcbioamd partitions with a Slurm + Apptainer profile, pulling and running containers on a cluster whose compute nodes have no internet, and the per-submission approval rule. Records that snakemake, cromwell and toil are gone. Load before running any multi-step pipeline or container here."
---

# Workflows and containers on Biocluster 4 (HPCBio)

Load `igb-cluster` first for partitions, ceilings, submission rules — and **hard rule
0: every `nextflow run` that dispatches to Slurm is a submission, and needs the user's
explicit yes first**, including `-resume` re-runs.

## What is available

| Tool | Status |
|---|---|
| `nextflow` | **present** — HPCBio builds `26.04.3-hpcbio` (default), `25.10.6-hpcbio`; general builds 25.10.2, 24.04.6, 22.09.7-edge |
| Apptainer / Singularity | **present**, `/usr/bin/apptainer` 1.5.3, no module needed |
| `snakemake`, `cromwell`, `toil`, `clusterflow` | **gone** |

**Nextflow is the only workflow manager on Biocluster 4.** If a user arrives with a
Snakemake workflow, say so plainly; the realistic routes are porting it to Nextflow or
running the steps as plain Slurm jobs with containers.

## Nextflow — use the HPCBio module

    module purge
    module load nextflow/26.04.3-Java-25.0.1-hpcbio

Measured 2026-11-12 (`module show`). The HPCBio modules differ from the general ones:

| Setting | Value | Consequence |
|---|---|---|
| `PATH` | `/home/groups/hpcbio/apps/nextflow` first | `nextflow` is a **wrapper** (below), not the launcher |
| `NF_REAL_BIN` | `.../nextflow-26.04.3/nextflow` | the real launcher the wrapper execs |
| `NXF_HOME` | `.../nextflow-26.04.3/.nextflow` | plugins/framework are shared and pre-fetched; **do not override it** with `$PWD/.nextflow` as the general skill suggests |
| `NXF_APPTAINER_CACHEDIR` | `/home/groups/hpcbio/singularity` | shared, group-writable (`hpcbio`) image cache, ~790 images already |
| `NXF_VER` | `26.04.3` | pinned |

Pick `25.10.6-hpcbio` only for a pipeline that pins `nextflowVersion` below 26.

### The wrapper and the CephFS hang

`/home` is CephFS. Nextflow can hang indefinitely polling a task's `.exitcode` /
`.command.trace` on CephFS (nextflow-io/nextflow#2695). For `nextflow run` the HPCBio
wrapper starts `nf-unstick.sh` detached, which periodically stats the files the
Nextflow JVM has open; it logs to `nf-unstick.log` in the launch directory. Leave it
on. `NF_UNSTICK=0` disables it for one invocation if it ever misbehaves.

The wrapper helps but does not catch everything: hangs still show up intermittently,
and in rare cases files other than `.exitcode` / `.command.trace` get stuck the same
way. **While a run is in flight, watch for lingering tasks** — a SLURM job that has
ended while Nextflow still counts the task as running:

    GRACE=10 scripts/nf-linger-check.sh <launch_dir> [tmux_session]
    # from a workstation:
    ssh biologin-hpcbio 'bash -s -- <launch_dir> <session>' < scripts/nf-linger-check.sh

It matches `[SLURM] submitted process … jobId` against `Task completed > TaskHandler[jobId:`
in `.nextflow.log`, asks `sacct` when each pending job ended, and for anything past the
grace period lists the work dir's `.exitcode`, `.command.trace`, `.command.err` and
`.command.out` (timestamps and exit code). It also reports the last `nf-unstick.log`
line and, if given, whether the tmux session is alive. Exit 1 means something is
lingering. Run it every ~5 min in a loop; it is read-only.

When it flags a task: check the listed files and `nf-unstick.log`, then **report to the
user** — do not `scancel`, `touch` files, or restart with `-resume` on your own; a restart
is a new submission (hard rule 0).

### Launch from the login node, never inside sbatch

Run the Nextflow head process on `biologin-hpcbio` in `tmux`/`screen`. It is a
lightweight scheduler, not compute — the documented exception to "no work on login
nodes". **Do not wrap `nextflow run` in `sbatch`**: the allocation would sit idle while
Nextflow submits more jobs from inside it. IGB asks for **at most 3 concurrent Nextflow
pipelines per user**.

The general skill records that Nextflow "already submits to Slurm site-wide". Do not
rely on that here: **set the executor and queue in a profile** so the partition is
explicit and reviewable:

```groovy
// conf/biocluster.config  (or a -c file)
apptainer {
    enabled    = true
    autoMounts = true
    cacheDir   = System.getenv('NXF_APPTAINER_CACHEDIR') ?: "${System.getenv('HOME')}/.apptainer/cache/nextflow"
}
executor {
    name            = 'slurm'
    queueSize       = 50
    submitRateLimit = '10 sec'
}
process {
    executor = 'slurm'
    queue    = 'hpcbioamd'          // or 'hpcbio'; 'normal' as shared fallback
    resourceLimits = [ cpus: 64, memory: 1500.GB, time: 7.d ]
}
```

Both private partitions are **single nodes**, so `resourceLimits` doubles as a courtesy
cap; `queueSize` bounds how much of the node one pipeline can take.

A typical launch, after the user has approved it:

    tmux new -s <run>
    module purge
    module load nextflow/26.04.3-Java-25.0.1-hpcbio
    cd /path/to/project
    nextflow run <pipeline> -profile biocluster -params-file params.yml \
        --outdir results -resume 2>&1 | tee -a run.log

**Tier A** (2026-11-12): an nf-core-template pipeline (`blast-profiler`, test profile)
ran end to end with this profile from `biologin-hpcbio` — 21 tasks on `hpcbioamd`, all
in Apptainer via the shared cache, `-qs 12`, `process.scratch = '/scratch'` (writable on
`compute-5-6`), 5 m 32 s wall clock including image pulls. `nf-unstick.log` showed the
helper attaching to the Nextflow JVM.

### No internet on compute nodes — images come from the head job

Nextflow pulls each container image **in the head process** (on the login node, which
has egress) before it submits the first task that needs it, and caches it in
`NXF_APPTAINER_CACHEDIR`. With the HPCBio module that cache is shared, so an image any
group member has used is already there. What still fails on a compute node is anything
a *task* downloads at runtime (a reference, a model, a pip package) — stage those on
the login node and pass them in as inputs.

`nextflow inspect <pipeline> -profile biocluster` lists the container images a run will
use, without submitting anything.

## Apptainer directly

    apptainer exec <image>.sif <command>
    apptainer exec --nv <image>.sif <command>        # GPU (gpu partition, or the Titan on hpcbio)

Pull **on the login node** into the shared cache:

    cd /home/groups/hpcbio/singularity
    apptainer pull <name>.sif docker://<registry>/<image>:<tag>

Binds: `apptainer.conf` has `mount home` and `mount tmp` on, so your `$HOME`, the
current directory and `/tmp` are visible. Other paths — `/home/groups/...` when it is
not the current directory, and the **reference mirrors** — must be bound:

    apptainer exec -B /private_stores/mirror <image>.sif \
        blastn -db "$EBROOTNCBIMINBLASTDB/blastdb_v5/core_nt" ...

(`/home/mirror` is a symlink to `/private_stores/mirror`; bind the real path.) With
`apptainer.autoMounts = true` Nextflow binds the real paths of `path` inputs for you,
including mirror directories.

Building an image inside a job cannot work — no internet, and `--fakeroot` is not
something to assume. Pull once, reuse. Prefer images already pinned elsewhere: an
nf-core module's `container` line, BioContainers, or `community.wave.seqera.io`.

## The rule that underlies all of this

Fetch images and data on the **login node**; run them on **compute nodes**; ask the
user before anything is submitted.
