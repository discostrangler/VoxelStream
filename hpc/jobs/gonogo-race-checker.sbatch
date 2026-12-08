#!/bin/bash
#SBATCH -J gonogo-race-checker
#SBATCH --account=torch_pr_60_general
#SBATCH --partition=cs
#SBATCH -c 1
#SBATCH --mem=2G
#SBATCH --time=72:00:00
#SBATCH --output=/scratch/%u/BIGDATA/bigdata-final-project/slurm_logs/%x_%j.out
#SBATCH --error=/scratch/%u/BIGDATA/bigdata-final-project/slurm_logs/%x_%j.err

# Race checker for the go/no-go submissions. One racer per account was
# submitted to a different partition; the first one to start running (or
# finish) wins the race and every other racer still held up gets cancelled.
# If the winner itself dies without finishing, the marker is released so the
# remaining racers can take over on their next start. The racers also guard
# themselves via the same marker file (see gonogo-subj01-caption.sbatch).

MARKER=/scratch/$USER/BIGDATA/bigdata-final-project/slurm_logs/gonogo-race.winner
# NOTE: sacct -j must take a comma-separated list. Given space-separated ids
# in one quoted string it silently reports only the first id, which made an
# earlier checker blind to every racer except the first.
RACE_JOBS="25690440,25690441,25690443,25690444,25690446,25690447"

owner_state() {
    sacct -j "$1" -X -n -P -o State 2>/dev/null | head -n1
}

echo "$(date) checker watching race jobs: $RACE_JOBS"

while true; do
    sleep 120

    states=$(sacct -j "$RACE_JOBS" -X -n -P -o JobID,State 2>/dev/null)

    winner=$(echo "$states" | awk -F'|' '$2=="RUNNING" || $2=="COMPLETED" {print $1; exit}')

    if [ -n "$winner" ]; then
        cur=$(cat "$MARKER" 2>/dev/null || true)
        need=true
        if [ -n "$cur" ]; then
            cst=$(owner_state "$cur")
            case "$cst" in PENDING|RUNNING|COMPLETED) need=false ;; esac
        fi
        if [ "$need" = true ]; then
            echo "$winner" > "$MARKER"
        fi

        others=""
        for id in ${RACE_JOBS//,/ }; do
            [ "$id" = "$winner" ] || others="$others $id"
        done
        echo "$(date) winner is $winner, cancelling still-held racers:$others"
        scancel $others
        echo "$(date) race over: winner $winner, marker $MARKER"
        exit 0
    fi

    cur=$(cat "$MARKER" 2>/dev/null || true)
    if [ -n "$cur" ]; then
        cst=$(owner_state "$cur")
        case "$cst" in
            PENDING|RUNNING|COMPLETED|"") ;;
            *)
                echo "$(date) marker owner $cur ended without success (state: $cst); releasing the race"
                rm -f "$MARKER"
                ;;
        esac
    fi

    alive=$(echo "$states" | awk -F'|' '$2=="PENDING" || $2=="RUNNING"' | wc -l)
    if [ "$alive" -eq 0 ]; then
        echo "$(date) no race job is pending or running anymore; race exhausted without a successful run"
        exit 1
    fi
done
