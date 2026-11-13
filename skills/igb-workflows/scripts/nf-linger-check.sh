#!/bin/bash
# nf-linger-check.sh — READ-ONLY check for Nextflow tasks stuck on CephFS.
#
# Flags tasks whose SLURM job ended more than GRACE minutes ago but that the
# Nextflow head process has not yet marked complete — the symptom of
# nextflow-io/nextflow#2695 (stale .exitcode / .command.trace on CephFS) that
# nf-unstick.sh normally clears, plus the rarer cases it does not.
#
# Usage (on biologin-hpcbio, or from a workstation):
#   nf-linger-check.sh <launch_dir> [tmux_session]
#   ssh biologin-hpcbio 'bash -s -- <launch_dir> [tmux_session]' < nf-linger-check.sh
# Env: GRACE=<minutes> (default 10; nf-unstick polls every 30 s, so 10 min is a real hang)
#
# It never cancels, touches or resubmits anything. Exit status: 0 nothing
# lingering, 1 lingering tasks found, 2 bad launch dir / no .nextflow.log.
set -u
D=${1:?usage: nf-linger-check.sh <launch_dir> [tmux_session]}
SESSION=${2:-}
GRACE=${GRACE:-10}
cd "$D" 2>/dev/null && [[ -f .nextflow.log ]] || { echo "no .nextflow.log in $D" >&2; exit 2; }
log=.nextflow.log
now=$(date +%s)

declare -A done_ids
for j in $(grep -oE 'Task completed > TaskHandler\[jobId: [0-9]+' "$log" | grep -oE '[0-9]+$'); do
    done_ids[$j]=1
done

nsub=0; npend=0; nling=0
while IFS='|' read -r jid name wd; do
    nsub=$((nsub+1))
    [[ -n ${done_ids[$jid]:-} ]] && continue
    npend=$((npend+1))
    IFS='|' read -r st end < <(sacct -j "$jid" -X -n -P -o State,End 2>/dev/null | head -1)
    case "$st" in
        COMPLETED*|FAILED*|CANCELLED*|TIMEOUT*|OUT_OF_ME*|NODE_FAIL*|PREEMPTED*)
            age=$(( (now - $(date -d "$end" +%s)) / 60 ))
            if (( age >= GRACE )); then
                nling=$((nling+1))
                echo "LINGERING jobId=$jid slurm=$st ended=${age}m ago :: $name"
                echo "  workDir=$wd"
                ( cd "$wd" 2>/dev/null &&
                  ls -la --time-style=+%F_%T .exitcode .command.trace .command.err .command.out 2>&1 | sed 's/^/    /'
                  echo "    .exitcode=[$(cat "$wd/.exitcode" 2>/dev/null)]" )
            fi ;;
    esac
done < <(grep -E '\[SLURM\] submitted process' "$log" |
         sed -E 's/.*submitted process (.*) > jobId: ([0-9]+); workDir: (.*)/\2|\1|\3/')

echo "STATUS $(date +%F_%H:%M) submitted=$nsub pending=$npend lingering=$nling squeue=$(squeue -u "$USER" -h | wc -l)"
[[ -f nf-unstick.log ]] && echo "UNSTICK $(tail -1 nf-unstick.log)" || echo "UNSTICK no nf-unstick.log (wrapper not used?)"
for f in run.log .nextflow.log; do
    [[ -f $f ]] && grep -aE 'Pipeline completed|ERROR ~|Execution cancelled' "$f" | tail -2 && break
done
if [[ -n $SESSION ]]; then
    tmux has-session -t "$SESSION" 2>/dev/null && echo "SESSION $SESSION running" || echo "SESSION $SESSION gone"
fi
(( nling == 0 ))
