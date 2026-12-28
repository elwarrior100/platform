#!/usr/bin/env bash
# Restore mode (modbus ADR-028): nothing writes while databases and the lake are restored, and Argo CD does not undo it.
#   ./scripts/restore-mode.sh on     pause Argo CD auto-sync, scale the WRITERS inventory to 0 and suspend CRONWRITERS.
#                                    Postgres and SeaweedFS stay up. Any kubectl error aborts; `on` is idempotent.
#                                    A CronJob already suspended BEFORE this flow is left suspended and recorded in
#                                    the separate pre-suspended record (see below); only the ones this flow suspends
#                                    go into the main state file (and are resumed at `off`).
#   ./scripts/restore-mode.sh off    turn the root app's auto-sync back on, re-apply suspend=true on the pre-suspended
#                                    CronJobs once Argo CD is healthy (its re-apply from git resets suspend=false on
#                                    them) and resume ONLY the main-recorded CronJobs. Without the state file `off`
#                                    REFUSES, changing nothing (it will not resume CronJobs blindly). If anything
#                                    fails after the root app was reactivated — including removing the records at the
#                                    end — root/Applications/writers/recorded CronJobs are put BACK to the restore
#                                    state before exiting (rollback), so a failed `off` never leaves the cluster
#                                    half-writing behind the operator.
#   ./scripts/restore-mode.sh status what is paused and what is scaled down
#   ./scripts/restore-mode.sh check  exit 0 only if no Application/ApplicationSet auto-syncs, every existing writer has
#                                    0 replicas/pods, every CRONWRITER has suspend=true, and no Airflow task or Job is
#                                    active (Pending counts). Every Job is checked against its pods too: any pod in a
#                                    non-terminal phase (Pending/Running/Unknown) fails, even with .status.active=0,
#                                    and so does a non-terminal pod whose Job is not in the listing (orphan). A numeric
#                                    .status.active > 0 (or garbage) fails. Otherwise a Job passes only with a true
#                                    Complete/Failed condition OR spec.suspend=true — active=0 alone proves nothing,
#                                    and succeeded/failed COUNTS are not terminal proof (failed=1 can still retry).
#                                    NotFound, an absent optional field and an API error are different states; any
#                                    error counts as "not on" (fails closed).
#   The cost-guard is a documented safety exception and stays armed; see CRONWRITERS below and ADR-017/ADR-028.
# State files, next to the first KUBECONFIG path (per cluster), one "ns/name" per line:
#   restore-mode-suspended-cronjobs      the CronJobs THIS flow suspended (resumed at `off`)
#   restore-mode-pre-suspended-cronjobs  the CronJobs already suspended BEFORE this flow (kept suspended: `off` and
#                                        the rollback re-apply suspend=true on them once Argo CD is healthy, because
#                                        its re-apply from git resets suspend=false)
# The PRE-suspended record WINS over the main one (also for entries older versions left in both files): a CronJob
# in both is kept suspended, never resumed. `on` merges into both (a second `on` keeps earlier records; one already
# in the PRE record is re-suspended without entering the main record); a successful `off` deletes both, and only
# then, with the rollback trap still armed and snapshots of both records taken first, so a failed rm of either
# file still rolls back with both. Without the main file `off` REFUSES. Note: git declares no suspend field for
# these CronJobs, so once the root app auto-syncs again Argo CD re-applies suspend=false on its own — hence the
# pre-suspended record; a CronJob that must stay suspended even across a manual resume needs suspend: true in its
# git manifest, not only a runtime patch.
# Why: every app has selfHeal, so a plain `kubectl scale` is reverted within minutes, and on a NEW cluster the DAGs
# start unpaused: Airflow and the writer would write into an empty lake before the restore. Why the root app first: it
# owns the Application and ApplicationSet objects, and while it auto-syncs it puts back the auto-sync this script removes
# from them; ApplicationSets regenerate their apps from a template, so the template loses auto-sync too.
# Uses the cluster of $KUBECONFIG (the local one by default), like every other script.
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"; show_target

# namespace/deployment: what writes to Postgres or the lake (only those that exist in this cluster are touched)
# R1 (2026-12-23): added despesas-api (writes to its own DB) and the Airflow api-server (can trigger DAGs from the UI).
# dashboard/ui is read-only (ui_reader) and ot-edge does not write to Postgres/lake directly — deliberately not listed.
WRITERS="ingest/writer ingest/collector airflow/airflow-scheduler airflow/airflow-dag-processor airflow/airflow-api-server data/lakefs superset/superset openmetadata/openmetadata despesas/despesas-api mlflow/mlflow"

# CronJobs that write to Postgres/the lake, publish backups or scale writers and must be suspended during a restore.
# Freshness/node-health jobs are read-only for the restored data. ops/cost-guard is a deliberate safety exception:
# it never writes to the restored databases/lake and stays armed so the zero-cost protection is not disabled. If it
# SOFTSTOPs the VM, the restore stops gracefully; resolve the cost alarm before resuming. See ADR-017/ADR-028.
CRONWRITERS="ingest/spool-retention data/lakefs-gc openmetadata/openmetadata-window mlflow/mlflow-window backup/pg-backup backup/lake-sync ops/lake-restore-drill"

# Records of the CronJobs (see the header). Next to the first kubeconfig path: per cluster, and absent when restore
# mode was never turned on from here — `off` refuses without the main one rather than guess.
STATE_FILE="$(dirname "${KUBECONFIG%%:*}")/restore-mode-suspended-cronjobs"
PRE_FILE="$(dirname "${KUBECONFIG%%:*}")/restore-mode-pre-suspended-cronjobs"

# Snapshots of both records, captured by `off` before any rm (empty until then): off_rollback re-suspends from
# them, so a failed rm of either file still rolls back with BOTH records even when one file is already gone.
STATE_SNAPSHOT=""; PRE_SNAPSHOT=""

# state_has <file> <ns/name>: is the entry recorded in <file>?
state_has() { [ -f "$1" ] && grep -Fxq "$2" "$1"; }

# state_add <file> <ns/name>: merge into the record, sorted and unique; earlier `on` runs keep their records
# (idempotent).
state_add() {
  local file="$1" tmp="$1.tmp"
  mkdir -p "$(dirname "$file")"
  { if [ -f "$file" ]; then cat "$file"; fi; printf '%s\n' "$2"; } | sort -u > "$tmp"
  mv "$tmp" "$file"
}

apps() { kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'; }

# Number of Applications and ApplicationSet templates whose automated sync is still absent. kubectl errors propagate.
argo_paused_count() {
  local apps_out sets_out
  # Bash 3.2 does not reliably inherit errexit inside command substitution: check both GETs explicitly.
  if ! apps_out=$(kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}={.spec.syncPolicy.automated}{"\n"}{end}'); then
    echo "cannot read Argo CD applications while verifying off" >&2; return 1
  fi
  if ! sets_out=$(kubectl -n argocd get applicationsets -o jsonpath='{range .items[*]}{.metadata.name}={.spec.template.spec.syncPolicy.automated}{"\n"}{end}'); then
    echo "cannot read Argo CD ApplicationSets while verifying off" >&2; return 1
  fi
  printf '%s\n%s\n' "$apps_out" "$sets_out" | awk -F= 'NF > 1 && $2 == "" {n++} END {print n+0}'
}

# Number of Applications not Synced/Healthy plus ApplicationSets with ErrorOccurred=True or with
# ResourcesUpToDate present and not True. The latter is absent in Argo CD 3.5.6 (installed here) and is only
# enforced when the 3.6+ field exists. Empty inventories and API errors are failures, not health.
argo_unready_count() {
  local apps_out sets_out apps_bad sets_bad
  if ! apps_out=$(kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}={.status.sync.status}={.status.health.status}{"\n"}{end}'); then
    echo "cannot verify Argo CD application health" >&2; return 1
  fi
  if ! sets_out=$(kubectl -n argocd get applicationsets -o jsonpath='{range .items[*]}{.metadata.name}={.status.conditions[?(@.type=="ResourcesUpToDate")].status}={.status.conditions[?(@.type=="ErrorOccurred")].status}{"\n"}{end}'); then
    echo "cannot verify Argo CD ApplicationSet conditions" >&2; return 1
  fi
  [ -n "$apps_out" ] || { echo "cannot verify Argo CD health: no Applications found" >&2; return 1; }
  [ -n "$sets_out" ] || { echo "cannot verify Argo CD health: no ApplicationSets found" >&2; return 1; }
  apps_bad=$(printf '%s\n' "$apps_out" | awk -F= 'NF < 3 || $2 != "Synced" || $3 != "Healthy" {n++} END {print n+0}')
  sets_bad=$(printf '%s\n' "$sets_out" | awk -F= 'NF < 2 || $3 == "True" || ($2 != "" && $2 != "True") {n++} END {print n+0}')
  echo $((apps_bad + sets_bad))
}

# pause_argo [label]: remove auto-sync from the root app first, then every ApplicationSet template and Application.
# Idempotent (merge null is a no-op when absent). Every kubectl call is checked: returns 1 on the first failure.
pause_argo() {
  local label=${1:-} sets_out app_out s a
  if ! kubectl -n argocd patch application root --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null; then
    echo "${label}cannot pause the root application" >&2; return 1
  fi
  # the project apps (ingest, ot, ...) come from ApplicationSets: their controller re-applies the template, auto-sync
  # included, so the template loses it too (the root app puts it back from git on `off`)
  if ! sets_out=$(kubectl -n argocd get applicationsets -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'); then
    echo "${label}cannot list ApplicationSets" >&2; return 1
  fi
  for s in $sets_out; do
    if ! kubectl -n argocd patch applicationset "$s" --type merge \
      -p '{"spec":{"template":{"spec":{"syncPolicy":{"automated":null}}}}}' >/dev/null; then
      echo "${label}cannot pause ApplicationSet $s" >&2; return 1
    fi
  done
  if ! app_out=$(apps); then
    echo "${label}cannot list Applications" >&2; return 1
  fi
  for a in $app_out; do
    if ! kubectl -n argocd patch application "$a" --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null; then
      echo "${label}cannot pause Application $a" >&2; return 1
    fi
  done
  echo "${label}Argo CD auto-sync paused on $(printf '%s\n' "$app_out" | awk 'NF {n++} END {print n+0}') applications"
}

# scale_writers_down: scale every existing writer to 0. NotFound is fine; any other error returns 1.
scale_writers_down() {
  local w ns d out
  for w in $WRITERS; do
    ns=${w%/*}; d=${w#*/}
    if ! out=$(kubectl -n "$ns" get deployment "$d" --ignore-not-found -o jsonpath='{.metadata.name}'); then
      echo "cannot read deployment $w" >&2; return 1
    fi
    [ -n "$out" ] || continue                                  # NotFound, not a masked kubectl error
    if ! kubectl -n "$ns" scale deployment "$d" --replicas=0 >/dev/null; then
      echo "cannot scale deployment $w to 0" >&2; return 1
    fi
    echo "scaled to 0: $w"
  done
}

# resuspend_record <file> <snapshot> <label>: patch suspend=true on every existing CronJob of the record. The
# snapshot (captured by `off` before any rm) wins when non-empty — a failed rm may already have removed the
# file; errors before the snapshot was taken still have the file on disk. Best effort: every entry is
# attempted, failures are reported and the return stays non-zero — a partial result must be visible, never silent.
resuspend_record() {
  local file="$1" snapshot="$2" label="$3" c ns cj out rc=0 record
  if [ -n "$snapshot" ]; then
    record=$snapshot
  elif [ -f "$file" ]; then
    record=$(cat "$file")
  else
    return 0
  fi
  while IFS= read -r c; do
    [ -n "$c" ] || continue
    ns=${c%/*}; cj=${c#*/}
    if ! out=$(kubectl -n "$ns" get cronjob "$cj" --ignore-not-found -o jsonpath='{.metadata.name}'); then
      echo "${label}cannot read cronjob $c" >&2; rc=1; continue
    fi
    [ -n "$out" ] || continue
    if ! kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":true}}' >/dev/null; then
      echo "${label}cannot re-suspend cronjob $c" >&2; rc=1
    else
      echo "${label}re-suspended cronjob: $c" >&2
    fi
  done <<< "$record"
  return "$rc"
}

# off_rollback: best-effort return to the restore state after a failed `off` (root/apps paused, writers at 0,
# recorded CronJobs re-suspended). Every step is attempted; failures are reported and the return stays non-zero —
# a partial rollback must be visible, never silent. Disk records are used when present and in-memory snapshots cover
# rm failures; if the main record was removed, a later `off` REFUSES rather than guessing the CronJob state.
off_rollback() {
  trap - ERR
  local rc=0
  echo "rollback: pausing Argo CD auto-sync again (root first)" >&2
  pause_argo "rollback: " || rc=1
  echo "rollback: scaling the writers back to 0" >&2
  scale_writers_down || rc=1
  echo "rollback: re-suspending the recorded CronJobs" >&2
  resuspend_record "$STATE_FILE" "$STATE_SNAPSHOT" "rollback: " || rc=1
  # the pre-suspended ones too: the root app was reactivated and its re-apply from git may have reset suspend=false
  resuspend_record "$PRE_FILE" "$PRE_SNAPSHOT" "rollback: " || rc=1
  if [ "$rc" -ne 0 ]; then
    echo "rollback INCOMPLETE: restore mode may not be fully back on — run: $0 check" >&2
  else
    echo "rollback done: restore mode is back on (verify with: $0 check)" >&2
  fi
  return "$rc"
}

# off_fail <reason>: a failed `off` after the root app was reactivated. Roll back to the restore state, then exit
# non-zero. Never leaves the cluster half-resumed behind the operator's back.
off_fail() {
  trap - ERR
  echo "ERROR: $1; rolling back to the restore state before exiting" >&2
  off_rollback || true
  exit 1
}

# check: prints every reason restore mode is not (fully) on; returns 0 only when there is none.
check() {
  local bad=0 out pods_out pod_counts job_keys ns d w c cj job active succeeded failed complete failedcond suspend _end n k cnt
  # 1. Argo CD: an app that still auto-syncs (selfHeal) puts the replicas back within seconds
  if ! out=$(kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}={.spec.syncPolicy.automated}{"\n"}{end}'); then
    echo "NOT SAFE: cannot read the Argo CD applications" >&2; return 1
  fi
  out=$(printf '%s\n' "$out" | grep -v -e '=$' -e '^$' | cut -d= -f1 | tr '\n' ' ' || true)
  [ -z "$out" ] || { echo "NOT SAFE: auto-sync still on: $out" >&2; bad=1; }
  # 1b. ApplicationSets: o template também não pode ter auto-sync (R1 follow-up, 2026-12-23)
  if ! out=$(kubectl -n argocd get applicationsets -o jsonpath='{range .items[*]}{.metadata.name}={.spec.template.spec.syncPolicy.automated}{"\n"}{end}'); then
    echo "NOT SAFE: cannot read the ApplicationSets" >&2; return 1
  fi
  out=$(printf '%s\n' "$out" | grep -v -e '=$' -e '^$' | cut -d= -f1 | tr '\n' ' ' || true)
  [ -z "$out" ] || { echo "NOT SAFE: ApplicationSet templates still auto-sync: $out" >&2; bad=1; }
  # 2. the writers: absent (NotFound: not installed in this cluster) is fine; any OTHER error is not
  for w in $WRITERS; do
    ns=${w%/*}; d=${w#*/}
    if ! out=$(kubectl -n "$ns" get deployment "$d" --ignore-not-found \
                 -o jsonpath='{.metadata.name} spec={.spec.replicas} pods={.status.replicas}'); then
      echo "NOT SAFE: cannot read deployment $w" >&2; bad=1; continue
    fi
    [ -n "$out" ] || continue                                      # NotFound
    case "$out" in
      *" spec=0 pods="|*" spec=0 pods=0") ;;                       # scaled to 0 and no pod left
      *) echo "NOT SAFE: $w is not at 0 (${out#* })" >&2; bad=1 ;;
    esac
  done
  # 3. CronJobs that write must be suspended. Include the name in the output: an empty result means NotFound;
  # "name suspend=" is an existing CronJob whose optional field is absent (Kubernetes defaults it to false).
  for c in $CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    if ! out=$(kubectl -n "$ns" get cronjob "$cj" --ignore-not-found \
               -o jsonpath='{.metadata.name}{" suspend="}{.spec.suspend}'); then
      echo "NOT SAFE: cannot read cronjob $c" >&2; bad=1; continue
    fi
    [ -n "$out" ] || continue                                      # NotFound
    [ "$out" = "$cj suspend=true" ] || { echo "NOT SAFE: cronjob $c is not suspended ($out)" >&2; bad=1; }
  done
  # 4. Airflow task pods (KubernetesExecutor) keep running after the scheduler stops: wait for them to finish
  if ! out=$(kubectl -n airflow get pods -l kubernetes_executor=True --ignore-not-found \
               -o jsonpath='{range .items[?(@.status.phase!="Succeeded")]}{.metadata.name}={.status.phase}{"\n"}{end}'); then
    echo "NOT SAFE: cannot read the Airflow task pods" >&2; bad=1
  else
    out=$(printf '%s\n' "$out" | grep -v -e '=Failed$' -e '^$' | tr '\n' ' ' || true)
    [ -z "$out" ] || { echo "NOT SAFE: Airflow task pods still running: $out" >&2; bad=1; }
  fi
  # 5. suspend=true prevents future CronJob runs but does not stop a Job/pod already active. This generic check
  # covers backup jobs, Argo hooks (migrate/import/Airflow) and Pending pods, not only the inventory above.
  # Every Job is checked against BOTH its .status and its pods (one pods listing; a pod carries the job-name
  # label in either spelling — legacy job-name or batch.kubernetes.io/job-name, sometimes both — and is counted
  # once). A Job passes only when ALL of these hold:
  #   - none of its pods is in a non-terminal phase (Pending/Running/Unknown/absent) — this fails whatever
  #     .status says, and so does a non-terminal pod whose Job is not even in the listing (orphan);
  #   - .status.active is not a number > 0 and not garbage;
  #   - it has a true Complete/Failed condition OR spec.suspend=true: active=0 (or absent) ALONE proves nothing
  #     (the controller can report 0 while pods are still starting, and a finished count is not a condition).
  # The trailing "=" keeps the line-based parsing unambiguous.
  if ! out=$(kubectl get jobs --all-namespaces -o jsonpath='{range .items[*]}{.metadata.namespace}{"/"}{.metadata.name}{"="}{.status.active}{"="}{.status.succeeded}{"="}{.status.failed}{"="}{.status.conditions[?(@.type=="Complete")].status}{"="}{.status.conditions[?(@.type=="Failed")].status}{"="}{.spec.suspend}{"="}{"\n"}{end}'); then
    echo "NOT SAFE: cannot read Jobs" >&2; bad=1
  else
    if ! pods_out=$(kubectl get pods --all-namespaces -o jsonpath='{range .items[*]}{.metadata.namespace}{"/"}{.metadata.labels.job-name}{"/"}{.metadata.labels.batch\.kubernetes\.io/job-name}{"/"}{.status.phase}{"\n"}{end}'); then
      echo "NOT SAFE: cannot read pods to prove Job inactivity" >&2; bad=1
    else
      # job key -> number of its pods in a non-terminal phase (Succeeded/Failed pods are terminal and fine)
      pod_counts=$(printf '%s\n' "$pods_out" | awk -F/ '{k = ($2 != "" ? $1 "/" $2 : ($3 != "" ? $1 "/" $3 : ""));
        if (k != "" && $4 != "Succeeded" && $4 != "Failed") print k}' | sort | uniq -c | awk '{print $2 "=" $1}')
      job_keys=$(printf '%s\n' "$out" | awk -F= 'NF {print $1}' | sort -u)
      while IFS='=' read -r job active succeeded failed complete failedcond suspend _end; do
        [ -n "$job" ] || continue
        n=$(printf '%s\n' "$pod_counts" | awk -F= -v k="$job" '$1 == k {print $2; f=1} END {if (!f) print 0}')
        if [ "$n" != 0 ]; then
          echo "NOT SAFE: Job $job has $n pod(s) in a non-terminal phase (Pending/Running/Unknown)" >&2; bad=1
          continue
        fi
        case "${active:-}" in
          "") ;;
          *[!0-9]*) echo "NOT SAFE: invalid active count for Job $job ($active)" >&2; bad=1; continue ;;
          *) if [ "$active" -gt 0 ]; then
               echo "NOT SAFE: Job $job still active ($active)" >&2; bad=1; continue
             fi ;;
        esac
        if [ "${complete:-}" != "True" ] && [ "${failedcond:-}" != "True" ] && [ "${suspend:-}" != "true" ]; then
          echo "NOT SAFE: Job $job has no Complete/Failed condition and spec.suspend is not true (active=${active:-absent} alone proves nothing; fails closed)" >&2
          bad=1
        fi
      done <<< "$out"
      # orphan pods: non-terminal pods labelled for a Job that is not in the listing (deleted Job, lingering pod)
      while IFS='=' read -r k cnt; do
        [ -n "$k" ] || continue
        if ! printf '%s\n' "$job_keys" | grep -Fxq "$k"; then
          echo "NOT SAFE: $cnt non-terminal pod(s) labelled for Job $k, which is not in the Jobs listing (orphan; fails closed)" >&2
          bad=1
        fi
      done <<< "$pod_counts"
    fi
  fi
  return "$bad"
}

case "${1:-}" in
  on)
    pause_argo ""
    scale_writers_down
    for w in $WRITERS; do
      ns=${w%/*}; d=${w#*/}
      if ! out=$(kubectl -n "$ns" get deployment "$d" --ignore-not-found -o jsonpath='{.metadata.name}'); then
        echo "cannot read deployment $w while waiting for pods" >&2; exit 1
      fi
      [ -n "$out" ] || continue
      for _ in $(seq 1 60); do       # until no pod of it is left (status.replicas disappears at 0)
        if ! r=$(kubectl -n "$ns" get deployment "$d" -o jsonpath='{.status.replicas}'); then
          echo "cannot read deployment $w while waiting for pods" >&2; exit 1
        fi
        [ -z "$r" ] || [ "$r" = 0 ] && break; sleep 2
      done
    done
    # Suspend the CronJobs that write; optional resources are distinguished from kubectl errors as above.
    # One already suspended BEFORE this flow is left suspended and recorded in the PRE-suspended record: the root
    # app's re-apply from git at `off` resets suspend=false on it (git declares no suspend field), and `off` /
    # off_rollback re-apply suspend=true from that record. Only the ones this flow suspends go into the main
    # record (and are resumed at `off`).
    mkdir -p "$(dirname "$STATE_FILE")"
    for c in $CRONWRITERS; do
      ns=${c%/*}; cj=${c#*/}
      if ! out=$(kubectl -n "$ns" get cronjob "$cj" --ignore-not-found \
                 -o jsonpath='{.metadata.name}{" suspend="}{.spec.suspend}'); then
        echo "cannot read cronjob $c; restore mode NOT fully on" >&2; exit 1
      fi
      [ -n "$out" ] || continue
      case "$out" in
        *" suspend=true")
          if state_has "$PRE_FILE" "$c"; then
            echo "cronjob already suspended before restore mode (recorded to keep it suspended): $c"
          elif state_has "$STATE_FILE" "$c"; then
            echo "cronjob already suspended by this flow: $c"
          else
            state_add "$PRE_FILE" "$c"
            echo "cronjob already suspended before restore mode (recorded to keep it suspended): $c"
          fi
          ;;
        *)
          kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":true}}' >/dev/null
          if state_has "$PRE_FILE" "$c"; then
            # Suspended BEFORE this flow (Argo CD or a hand may have reset suspend=false meanwhile): re-apply
            # suspend=true but keep the PRE record only — at `off` the pre-suspended state wins over this
            # flow's record, so it is never resumed behind the operator's back.
            echo "re-suspended cronjob (suspended before restore mode; kept in the pre-suspended record): $c"
          else
            state_add "$STATE_FILE" "$c"
            echo "suspended cronjob: $c"
          fi
          ;;
      esac
    done
    [ -f "$STATE_FILE" ] || : > "$STATE_FILE"   # `on` ran here even if no CronJob existed: `off` can tell
    # R1 follow-up (2026-12-23): só declara ON depois de o check passar (fail-closed).
    if check; then
      echo "restore mode ON: restore the databases (scripts/restore-databases.sh) and the lake, then: $0 off"
    else
      echo "restore mode NOT fully on — resolve os problemas acima antes de restaurar" >&2
      exit 1
    fi
    ;;
  off)
    if [ ! -f "$STATE_FILE" ]; then
      echo "REFUSED: $STATE_FILE does not exist: there is no record of what 'on' suspended, so 'off' will not" >&2
      echo "resume CronJobs blindly (one suspended before the restore must stay suspended). Nothing was changed." >&2
      echo "If restore mode was turned on with this script, run 'off' with the same KUBECONFIG; otherwise inspect" >&2
      echo "each CronJob by hand: kubectl -n <ns> get cronjob <name> -o jsonpath='{.spec.suspend}'" >&2
      exit 1
    fi
    # From here on, ANY failure must put the cluster back to the restore state before exiting (see the header) —
    # including the root patch itself: an ambiguous failure (the server may have applied it before reporting
    # the error) must not exit without a rollback. The trap is armed BEFORE the first mutation; explicitly
    # checked commands call off_fail, anything unguarded is caught by the ERR trap.
    trap 'off_fail "unexpected command failure"' ERR
    if ! kubectl -n argocd patch application root --type merge \
      -p '{"spec":{"syncPolicy":{"automated":{"prune":true,"selfHeal":true}}}}' >/dev/null; then
      off_fail "cannot reactivate the root application"
    fi
    echo "root auto-sync back on: it re-applies the Applications from git, and they put their replicas back"
    paused=1; unready=1
    for _ in $(seq 1 60); do
      if ! paused=$(argo_paused_count); then
        off_fail "cannot verify Argo CD auto-sync"
      fi
      if ! unready=$(argo_unready_count); then
        off_fail "cannot verify Argo CD health"
      fi
      [ "$paused" = 0 ] && [ "$unready" = 0 ] && break; sleep 5
    done
    [ "$paused" = 0 ] || off_fail "$paused Applications/ApplicationSets still without auto-sync"
    [ "$unready" = 0 ] || off_fail "$unready Applications/ApplicationSets not ready"
    echo "applications and ApplicationSets back with auto-sync; all Applications Synced/Healthy"
    # The root app has re-applied git by now, and git declares no suspend field: Argo CD has reset suspend=false
    # on the CronJobs that were ALREADY suspended before restore mode. Re-apply suspend=true on EVERY entry of
    # the pre-suspended record BEFORE resuming anything, so they never run behind the operator's back. The PRE
    # record wins over the main one (also for entries older versions left in both files).
    if [ -f "$PRE_FILE" ]; then
      while IFS= read -r c; do
        [ -n "$c" ] || continue
        ns=${c%/*}; cj=${c#*/}
        if ! out=$(kubectl -n "$ns" get cronjob "$cj" --ignore-not-found -o jsonpath='{.metadata.name}'); then
          off_fail "cannot read cronjob $c while re-suspending"
        fi
        [ -n "$out" ] || continue
        if ! kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":true}}' >/dev/null; then
          off_fail "cannot re-suspend cronjob $c"
        fi
        echo "re-suspended cronjob: $c (suspended before restore mode; Argo CD had reset suspend=false)"
      done < "$PRE_FILE"
    fi
    # Only after Argo is healthy do we resume the CronJobs — and only the main-recorded ones, and never one that
    # is in the pre-suspended record too (PRE wins). If either wait fails, nothing is resumed behind the
    # operator's back (off_fail rolls back first).
    for c in $CRONWRITERS; do
      ns=${c%/*}; cj=${c#*/}
      if ! out=$(kubectl -n "$ns" get cronjob "$cj" --ignore-not-found -o jsonpath='{.metadata.name}'); then
        off_fail "cannot read cronjob $c while resuming"
      fi
      [ -n "$out" ] || continue
      if state_has "$PRE_FILE" "$c"; then
        echo "kept suspended: $c (suspended before restore mode; suspend=true re-applied above)"
      elif state_has "$STATE_FILE" "$c"; then
        kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":false}}' >/dev/null
        echo "resumed cronjob: $c (suspended by restore mode)"
      else
        echo "kept suspended: $c (not recorded by restore mode; left as found)"
      fi
    done
    # Snapshots of BOTH records before any rm: off_rollback re-suspends from them, so a failed rm of either
    # file still rolls back with both records even when one file is already gone. (Errors before this point
    # still have both files on disk, and off_rollback reads those.) The ERR trap stays armed until both removals
    # succeed. Order: the MAIN record goes first — if the second rm (PRE) then fails, the main record is already
    # gone and the next `off` REFUSES (fail-closed) instead of resuming with a lost pre-suspended record; if the
    # first rm fails, both records survive and a later `off` still has everything.
    STATE_SNAPSHOT=$(cat "$STATE_FILE")
    PRE_SNAPSHOT=""
    if [ -f "$PRE_FILE" ]; then PRE_SNAPSHOT=$(cat "$PRE_FILE"); fi
    rm -f "$STATE_FILE" || off_fail "cannot remove $STATE_FILE"
    rm -f "$PRE_FILE" || off_fail "cannot remove $PRE_FILE"
    trap - ERR
    echo "restore mode OFF: the recorded CronJobs are resumed; $0 check verifies nothing is paused"
    ;;
  status)
    kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.syncPolicy.automated}{"\n"}{end}' \
      | awk -F'\t' '{print ($2=="" ? "PAUSED " : "auto   ") $1}'
    for w in $WRITERS; do
      ns=${w%/*}; d=${w#*/}
      r=$(kubectl -n "$ns" get deployment "$d" -o jsonpath='{.spec.replicas}' 2>/dev/null) && echo "replicas=$r  $w"
    done
    if check 2>/dev/null; then echo "restore mode: fully ON (nothing writes)"; else echo "restore mode: NOT fully on ($0 check says why)"; fi
    ;;
  check)
    if check; then echo "restore mode: fully ON (nothing writes)"; else exit 1; fi
    ;;
  *) echo "usage: $0 on|off|status|check" >&2; exit 2 ;;
esac
