#!/usr/bin/env bash
# Restore mode (modbus ADR-028): nothing writes while databases and the lake are restored, and Argo CD does not undo it.
#   ./scripts/restore-mode.sh on     pause Argo CD auto-sync (the root app first, then every app), then scale to 0 what
#                                    writes: the ingest writer and collector, Airflow's scheduler and DAG processor
#                                    (no DAG runs), lakeFS, Superset, OpenMetadata. Postgres and SeaweedFS stay up.
#   ./scripts/restore-mode.sh off    turn the root app's auto-sync back on: it re-applies every Application from git
#                                    (with selfHeal), and each app puts its replicas back. Nothing else to undo by hand.
#   ./scripts/restore-mode.sh status what is paused and what is scaled down
#   ./scripts/restore-mode.sh check  exit 0 only if restore mode is completely on: no Application auto-syncs, every
#                                    writer below that exists has 0 replicas wanted AND 0 pods left, and no Airflow task
#                                    pod is still running. Any kubectl error counts as "not on" (fails closed). The
#                                    restore scripts call it: it is the one definition of "nothing writes".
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
WRITERS="ingest/writer ingest/collector airflow/airflow-scheduler airflow/airflow-dag-processor airflow/airflow-api-server data/lakefs superset/superset openmetadata/openmetadata despesas/despesas-api"

# CronJobs that write to Postgres/the lake and must be suspended during a restore (R1, 2026-12-23).
# Read-only jobs (freshness checks, node-health, cost-guard) are deliberately not suspended.
CRONWRITERS="ingest/spool-retention data/lakefs-gc openmetadata/openmetadata-window"

apps() { kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'; }

# check: prints every reason restore mode is not (fully) on; returns 0 only when there is none.
check() {
  local bad=0 out ns d w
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
  # 3. CronJobs that write must be suspended (R1, 2026-12-23)
  for c in $CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    if ! out=$(kubectl -n "$ns" get cronjob "$cj" --ignore-not-found -o jsonpath='{.spec.suspend}'); then
      echo "NOT SAFE: cannot read cronjob $c" >&2; bad=1; continue
    fi
    [ -n "$out" ] || continue                                      # NotFound
    [ "$out" = "true" ] || { echo "NOT SAFE: cronjob $c is not suspended" >&2; bad=1; }
  done
  # 4. Airflow task pods (KubernetesExecutor) keep running after the scheduler stops: wait for them to finish
  if ! out=$(kubectl -n airflow get pods -l kubernetes_executor=True --ignore-not-found \
               -o jsonpath='{range .items[?(@.status.phase!="Succeeded")]}{.metadata.name}={.status.phase}{"\n"}{end}'); then
    echo "NOT SAFE: cannot read the Airflow task pods" >&2; bad=1
  else
    out=$(printf '%s\n' "$out" | grep -v -e '=Failed$' -e '^$' | tr '\n' ' ' || true)
    [ -z "$out" ] || { echo "NOT SAFE: Airflow task pods still running: $out" >&2; bad=1; }
  fi
  return "$bad"
}

case "${1:-}" in
  on)
    kubectl -n argocd patch application root --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
    # the project apps (ingest, ot, ...) come from ApplicationSets: their controller re-applies the template, auto-sync
    # included, so the template loses it too (the root app puts it back from git on `off`)
    for s in $(kubectl -n argocd get applicationsets -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'); do
      # R1 follow-up (2026-12-23): sem || true — um patch falhado DEVE abortar (fail-closed).
      kubectl -n argocd patch applicationset "$s" --type json \
        -p '[{"op":"remove","path":"/spec/template/spec/syncPolicy/automated"}]' >/dev/null
    done
    for a in $(apps); do
      kubectl -n argocd patch application "$a" --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
    done
    echo "Argo CD auto-sync paused on $(apps | wc -l | tr -d ' ') applications"
    for w in $WRITERS; do
      ns=${w%/*}; d=${w#*/}
      if kubectl -n "$ns" get deployment "$d" >/dev/null 2>&1; then
        kubectl -n "$ns" scale deployment "$d" --replicas=0 >/dev/null && echo "scaled to 0: $w"
      fi
    done
    for w in $WRITERS; do
      ns=${w%/*}; d=${w#*/}
      kubectl -n "$ns" get deployment "$d" >/dev/null 2>&1 || continue
      for _ in $(seq 1 60); do       # until no pod of it is left (status.replicas disappears at 0)
        r=$(kubectl -n "$ns" get deployment "$d" -o jsonpath='{.status.replicas}')
        [ -z "$r" ] || [ "$r" = 0 ] && break; sleep 2
      done
    done
    # Suspend the CronJobs that write (R1, 2026-12-23)
    for c in $CRONWRITERS; do
      ns=${c%/*}; cj=${c#*/}
      if kubectl -n "$ns" get cronjob "$cj" >/dev/null 2>&1; then
        kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":true}}' >/dev/null && echo "suspended cronjob: $c"
      fi
    done
    # R1 follow-up (2026-12-23): só declara ON depois de o check passar (fail-closed).
    if check; then
      echo "restore mode ON: restore the databases (scripts/restore-databases.sh) and the lake, then: $0 off"
    else
      echo "restore mode NOT fully on — resolve os problemas acima antes de restaurar" >&2
      exit 1
    fi
    ;;
  off)
    kubectl -n argocd patch application root --type merge \
      -p '{"spec":{"syncPolicy":{"automated":{"prune":true,"selfHeal":true}}}}' >/dev/null
    echo "root auto-sync back on: it re-applies the Applications from git, and they put their replicas back"
    # Resume the CronJobs that were suspended (R1, 2026-12-23). The git manifests have suspend:false
    # for these, so Argo CD selfHeal would also restore them — but do it explicitly so the resume
    # does not depend on the next sync cycle.
    for c in $CRONWRITERS; do
      ns=${c%/*}; cj=${c#*/}
      if kubectl -n "$ns" get cronjob "$cj" >/dev/null 2>&1; then
        kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":false}}' >/dev/null && echo "resumed cronjob: $c"
      fi
    done
    for _ in $(seq 1 60); do
      paused=$(kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}={.spec.syncPolicy.automated}{"\n"}{end}' | grep -c '=$' || true)
      [ "$paused" = 0 ] && break; sleep 5
    done
    echo "applications still without auto-sync: ${paused:-?} (0 expected; check: $0 status)"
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
