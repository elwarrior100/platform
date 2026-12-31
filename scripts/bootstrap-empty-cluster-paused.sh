#!/usr/bin/env bash
# Paused bootstrap of an EMPTY cluster (follow-up of the 2026-12-27 block on the empty-cluster rebuild, ADR-028).
# v4, after review round v3 + the main session's source fix in scripts/restore-databases.sh (mlflow is now
# CONDITIONAL there: Application mlflow in argocd OR Deployment mlflow in namespace mlflow => MLFLOW_ENABLED;
# both absent => explicit skip; API error or unexpected response => refuse). This script mirrors that
# conditionality EXACTLY instead of treating `wait_secret mlflow mlflow` as unconditional text:
#   - the static restore-secret inventory excludes mlflow/mlflow (it is NOT parsed as unconditional);
#   - mlflow/mlflow becomes required only when the cluster condition says so: the paused render contains
#     Application mlflow (the app this script's own step 2 registers — the banner only prints if step 2
#     fully succeeded, so the prediction is exact; restore-databases.sh itself counts "a paused bootstrap"
#     as enabling mlflow), OR the cluster reads detect Application mlflow in argocd / Deployment mlflow in
#     namespace mlflow (retry or manual presence). The cluster reads mirror restore-databases.sh's detection
#     commands exactly (same jsonpath/--ignore-not-found, response must be '' or 'mlflow', anything else
#     refuses), guarded by namespace existence so a pre-bootstrap cluster without those namespaces is a clean
#     "absent" while an API error still refuses. The condition is re-checked at final verification (the
#     restore re-detects at restore time).
#   - consequence: FRESH Oracle (no mlflow app in envs/oracle/apps, no Deployment) does NOT require
#     mlflow/mlflow and does NOT refuse; local (paused Application mlflow registered in step 2) requires the
#     ExternalSecret + the secret before the banner; a retry where either exists makes it mandatory (and
#     refuses pre-mutation if no ExternalSecret manifest exists in that environment).
#   - decision recorded (main session): do NOT create envs/oracle/secret-store/mlflow.yaml and do NOT extend
#     the ClusterSecretStore conditions without ADR-027 step 9.
# Remaining design (v2/v3, unchanged): pre-mutation structured guard with FRESH (vacuity outside kube-system)
# vs INVENTORY (quiescent w.r.t. derived inventory) modes; rigid pod ownership via ownerReferences; neutral
# backstop/messages (banner only after all checks); bounded waits, existence-only secrets; restore-secret
# mapping with kind validation; Postgres+ESO only, nothing else started; never off, never restore.
# Default mode is DRY-RUN (plan only, zero mutations); --apply performs the mutations.
# Usage: bootstrap-empty-cluster-paused.sh --environment local|oracle --context <kubectl-context> [--apply]
# Env: KUBECONFIG (required, set explicitly), BOOTSTRAP_WAIT_ATTEMPTS (default 36), BOOTSTRAP_WAIT_SLEEP
# (default 5s). Test hooks (read-only path overrides): BOOTSTRAP_ESO_LOCAL_KEY_SCRIPT, BOOTSTRAP_SECRET_STORE
# (the secret-store directory defaults to its dirname), BOOTSTRAP_SECRET_STORE_DIR.
# See docs/bootstrap-paused-design.md. The existence of this script does NOT unblock the rebuild: that stays
# BLOCKED until independent review and an authorised real drill (see the design doc).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

WAIT_ATTEMPTS="${BOOTSTRAP_WAIT_ATTEMPTS:-36}"
WAIT_SLEEP="${BOOTSTRAP_WAIT_SLEEP:-5}"

fail() { echo "ERROR: $*" >&2; exit 1; }
step() { echo "== $*"; }

# Backstop reminder, deliberately NEUTRAL: it must never claim a paused/verified state that was not proven.
trap 'echo "ABORTED: bootstrap stopped before completion; no ready state was declared. Verify the cluster state manually before any further step (e.g. kubectl -n argocd get applications; kubectl get jobs --all-namespaces)." >&2' ERR

usage() {
  cat >&2 <<EOF
usage: $0 --environment local|oracle --context <kubectl-context> [--apply]
  --environment  target environment, explicit (never inferred from the cluster)
  --context      expected kubectl current-context; mismatch refuses (fail-closed)
  --apply        perform the mutations; without it the script is a dry-run (default)
  -h, --help     this text
env: KUBECONFIG must be set explicitly; BOOTSTRAP_WAIT_ATTEMPTS/BOOTSTRAP_WAIT_SLEEP tune the bounded waits.
EOF
}

ENVIRONMENT="" CONTEXT="" APPLY=0
while [ $# -gt 0 ]; do
  case "$1" in
    --environment)  ENVIRONMENT="${2:-}"; shift 2 ;;
    --environment=*) ENVIRONMENT="${1#*=}"; shift ;;
    --context)      CONTEXT="${2:-}"; shift 2 ;;
    --context=*)    CONTEXT="${1#*=}"; shift ;;
    --apply)        APPLY=1; shift ;;
    -h|--help)      usage; exit 0 ;;
    *)              echo "unknown argument: $1" >&2; usage; exit 2 ;;
  esac
done
[ -n "$ENVIRONMENT" ] || { usage; exit 2; }
[ -n "$CONTEXT" ] || { usage; exit 2; }
case "$ENVIRONMENT" in
  local|oracle) ;;
  *) echo "ERROR: --environment must be local or oracle (got '$ENVIRONMENT')" >&2; exit 2 ;;
esac
[ -n "${KUBECONFIG:-}" ] || fail "KUBECONFIG is not set. Export it explicitly for the target cluster; this script never guesses it."

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

# Read-only path overrides (test hooks; default to the repo files).
ESO_LOCAL_KEY_SCRIPT="${BOOTSTRAP_ESO_LOCAL_KEY_SCRIPT:-$ROOT/scripts/eso-local-key.sh}"
SECRET_STORE="${BOOTSTRAP_SECRET_STORE:-$ROOT/envs/$ENVIRONMENT/secret-store/cluster-secret-store.yaml}"
SECRET_STORE_DIR="${BOOTSTRAP_SECRET_STORE_DIR:-$(dirname "$SECRET_STORE")}"

# ---------------------------------------------------------------- derivations (local files only, fail-closed)
for f in "envs/$ENVIRONMENT/root-app.yaml" "envs/$ENVIRONMENT/apps" \
         "platform/k8s/bootstrap-paused/$ENVIRONMENT/kustomization.yaml" \
         "platform/argocd/apps/external-secrets.yaml" \
         "platform/k8s/secrets/data.yaml" "platform/k8s/00-namespaces.yaml" \
         "platform/k8s/postgres/postgres.yaml" "platform/k8s/postgres/priorityclass.yaml" \
         "scripts/install-argocd.sh" "scripts/restore-mode.sh" "scripts/restore-databases.sh" \
         "scripts/bootstrap-postgres-ingest.sh" "scripts/bootstrap-postgres-serving.sh" \
         "scripts/bootstrap-postgres-despesas.sh" "$SECRET_STORE"; do
  [ -e "$ROOT/$f" ] || [ -e "$f" ] || fail "required repo file missing: $f"
done

# The writer/cronwriter inventories are restore-mode's own: derive them, never duplicate them.
WRITERS=$(sed -n 's/^WRITERS="\(.*\)"$/\1/p' "$ROOT/scripts/restore-mode.sh")
CRONWRITERS=$(sed -n 's/^CRONWRITERS="\(.*\)"$/\1/p' "$ROOT/scripts/restore-mode.sh")
[ -n "$WRITERS" ] || fail "cannot derive WRITERS from scripts/restore-mode.sh"
[ -n "$CRONWRITERS" ] || fail "cannot derive CRONWRITERS from scripts/restore-mode.sh"

# ESO chart repo/version/values: the external-secrets Application is the single source of truth.
# LOW-6: the valuesObject extraction uses only match()/substr() — no interval regexes, so it works on the
# old macOS awk (one-true-awk) as well as GNU awk.
ESO_APP="$ROOT/platform/argocd/apps/external-secrets.yaml"
ESO_REPO=$(awk '/repoURL:/{u=$2} /chart: external-secrets/{print u; exit}' "$ESO_APP")
ESO_VERSION=$(awk '/chart: external-secrets/{f=1} f && /targetRevision:/{print $2; exit}' "$ESO_APP")
[ -n "$ESO_REPO" ] || fail "cannot derive the ESO chart repoURL from platform/argocd/apps/external-secrets.yaml"
[ -n "$ESO_VERSION" ] || fail "cannot derive the ESO chart version from platform/argocd/apps/external-secrets.yaml"
awk '
  /^[[:space:]]*valuesObject:[[:space:]]*$/ { match($0, /[^ ]/); indent = RSTART - 1; inblock = 1; next }
  inblock {
    if ($0 ~ /^[[:space:]]*$/) { print ""; next }
    match($0, /[^ ]/); cur = RSTART - 1
    if (cur <= indent && $0 !~ /^[[:space:]]*#/) { inblock = 0; next }
    strip = indent + 2; lead = 0
    while (lead < strip && substr($0, lead + 1, 1) == " ") lead++
    print substr($0, lead + 1)
  }' "$ESO_APP" > "$TMP/eso-values.yaml"
grep -q '^installCRDs: true$' "$TMP/eso-values.yaml" || fail "extracted ESO values lack 'installCRDs: true' (shape drift in external-secrets.yaml?)"
grep -q '@sha256:' "$TMP/eso-values.yaml" || fail "extracted ESO values lack a digest-pinned image tag (shape drift in external-secrets.yaml?)"
ESO_IMAGE_TAG=$(grep -oE '[^ "{]*@sha256:[a-f0-9]{64}' "$TMP/eso-values.yaml" | head -1)
[ -n "$ESO_IMAGE_TAG" ] || fail "cannot derive the ESO image tag from the extracted values"

# The data secrets (needed by Postgres itself): the ExternalSecrets of platform/k8s/secrets/data.yaml.
DATA_SECRETS=$(awk '
  /^---$/ { if (kind == "ExternalSecret" && name != "" && ns != "") print ns "/" name; kind = ""; name = ""; ns = ""; next }
  /^kind: / { kind = $2 }
  /^  name: / { name = $2 }
  /^  namespace: / { ns = $2 }
  END { if (kind == "ExternalSecret" && name != "" && ns != "") print ns "/" name }' \
  "$ROOT/platform/k8s/secrets/data.yaml")
[ -n "$DATA_SECRETS" ] || fail "cannot derive the data secrets from platform/k8s/secrets/data.yaml"

# STATIC restore-secret inventory: the unconditional wait_secret calls of the restore path
# (restore-databases.sh + the bootstrap-postgres-* scripts it calls) + the data secrets. mlflow/mlflow is
# deliberately EXCLUDED here: since the main session's source fix it is CONDITIONAL per cluster (Application
# mlflow in argocd OR Deployment mlflow in namespace mlflow — evaluated below against the cluster and the
# paused render, mirroring restore-databases.sh), not an unconditional text parse. Optional if-guarded
# secrets (ops-monitor, superset, ui-reader) use `if kubectl get secret` directly, not wait_secret, so they
# are correctly excluded; install-airflow.sh's extra waits are not part of the restore path.
grep -hE '^[[:space:]]*wait_secret [a-z0-9-]+ [a-z0-9-]+' \
  "$ROOT/scripts/restore-databases.sh" \
  "$ROOT/scripts/bootstrap-postgres-ingest.sh" \
  "$ROOT/scripts/bootstrap-postgres-serving.sh" \
  "$ROOT/scripts/bootstrap-postgres-despesas.sh" \
  | awk '{print $2 "/" $3}' | sort -u > "$TMP/restore-waits.txt"
[ -s "$TMP/restore-waits.txt" ] || fail "cannot derive the restore wait_secret inventory from the restore scripts"
grep -vx 'mlflow/mlflow' "$TMP/restore-waits.txt" > "$TMP/required.txt" || true
printf '%s\n' "$DATA_SECRETS" >> "$TMP/required.txt"
sort -u "$TMP/required.txt" -o "$TMP/required.txt"

# Secret zero (local): derive name/namespace from scripts/eso-local-key.sh and cross-check EVERY secretRef
# of the ClusterSecretStore (LOW-5: privatekey + fingerprint + any future one — not just the first).
# Oracle: no secret zero exists; the store must declare principalType: InstancePrincipal.
ESO_ZERO_NS="" ESO_ZERO_NAME=""
if [ "$ENVIRONMENT" = local ]; then
  [ -e "$ESO_LOCAL_KEY_SCRIPT" ] || fail "required repo file missing: scripts/eso-local-key.sh"
  ZERO_LINE=$(grep -E 'kubectl -n [a-z0-9-]+ create secret generic [a-z0-9-]+' "$ESO_LOCAL_KEY_SCRIPT" | head -1)
  [ -n "$ZERO_LINE" ] || fail "cannot derive the secret zero from scripts/eso-local-key.sh (no 'kubectl -n <ns> create secret generic <name>' line)"
  ESO_ZERO_NS=$(printf '%s\n' "$ZERO_LINE" | sed -E 's/.*kubectl -n ([a-z0-9-]+) create secret generic ([a-z0-9-]+).*/\1/')
  ESO_ZERO_NAME=$(printf '%s\n' "$ZERO_LINE" | sed -E 's/.*kubectl -n ([a-z0-9-]+) create secret generic ([a-z0-9-]+).*/\2/')
  # Every secretRef name/namespace in the store (portable awk: match()/substr(), no intervals).
  awk '
    /secretRef:/ { inref=1; match($0, /[^ ]/); refindent=RSTART-1; next }
    inref {
      if ($0 ~ /^[[:space:]]*$/) next
      match($0, /[^ ]/); cur=RSTART-1
      if (cur <= refindent) { inref=0; next }
      line=$0
      if (line ~ /^[[:space:]]*name:/) { sub(/^[[:space:]]*name:[[:space:]]*/, "", line); print "name " line }
      else if (line ~ /^[[:space:]]*namespace:/) { sub(/^[[:space:]]*namespace:[[:space:]]*/, "", line); print "ns " line }
    }' "$SECRET_STORE" > "$TMP/refs.txt"
  [ -s "$TMP/refs.txt" ] || fail "no secretRef name/namespace found in the ClusterSecretStore"
  grep -q '^name ' "$TMP/refs.txt" || fail "no secretRef name found in the ClusterSecretStore"
  grep -q '^ns ' "$TMP/refs.txt" || fail "no secretRef namespace found in the ClusterSecretStore"
  REFS_OK=1
  while IFS=' ' read -r rkind rval; do
    [ -n "${rkind:-}" ] || continue
    case "$rkind" in
      name) [ "$rval" = "$ESO_ZERO_NAME" ] || REFS_OK=0 ;;
      ns)   [ "$rval" = "$ESO_ZERO_NS" ] || REFS_OK=0 ;;
    esac
  done < "$TMP/refs.txt"
  if [ "$REFS_OK" != 1 ]; then
    fail "secret zero drift: scripts/eso-local-key.sh creates $ESO_ZERO_NS/$ESO_ZERO_NAME but the ClusterSecretStore secretRef(s) reference:
$(sed 's/^/  /' "$TMP/refs.txt")
refusing (fail-closed)"
  fi
else
  grep -q 'principalType: InstancePrincipal' "$SECRET_STORE" \
    || fail "oracle ClusterSecretStore does not declare principalType: InstancePrincipal — a secret zero may be required; refusing (fail-closed)"
fi

# ---------------------------------------------------------------- embedded helpers (written before use)
cat > "$TMP/map_secrets.py" <<'PY'
import os
import re
import sys

tmp, required_file, candidates_file = sys.argv[1], sys.argv[2], sys.argv[3]
required = [l.strip() for l in open(required_file) if l.strip()]
candidates = [l.strip() for l in open(candidates_file) if l.strip()]


def docs(text):
    return [d for d in re.split(r"^---\s*$", text, flags=re.M) if d.strip()]


def grab(doc, pat):
    m = re.search(pat, doc, re.M)
    return m.group(1).strip() if m else None


mapping = {}
problems = []
for path in candidates:
    with open(path) as fh:
        text = fh.read()
    for doc in docs(text):
        kind = grab(doc, r"^kind:\s*(\S+)\s*$")
        if kind != "ExternalSecret":
            if kind in ("Secret", "Deployment", "StatefulSet", "Job", "CronJob", "DaemonSet"):
                problems.append("%s contains a literal kind: %s doc — refusing (kind validation)" % (path, kind))
            continue
        ns = grab(doc, r"^  namespace:\s*(\S+)\s*$")
        name = grab(doc, r"^  name:\s*(\S+)\s*$")
        tname = None
        m = re.search(r"^  target:\s*\n(?:^[ \t]+.*\n)*?^    name:\s*(\S+)", doc, re.M)
        if m:
            tname = m.group(1).strip()
        if not tname:
            m = re.search(r"target:\s*\{[^}]*?name:\s*([^,}\s]+)", doc)
            if m:
                tname = m.group(1).strip()
        if not tname:
            tname = name
        if not ns or not tname:
            problems.append("%s: ExternalSecret without namespace/target name" % path)
            continue
        key = (ns, tname)
        if key in mapping:
            problems.append("duplicate ExternalSecret for %s/%s in %s and %s" % (ns, tname, mapping[key][0], path))
            continue
        mapping[key] = (path, doc)

out, unmapped = [], []
for req in required:
    ns, _, name = req.partition("/")
    if (ns, name) in mapping:
        out.append(mapping[(ns, name)][1].strip())
    else:
        unmapped.append(req)

with open(os.path.join(tmp, "restore-secrets.yaml"), "w") as fh:
    fh.write("\n---\n".join(out) + ("\n" if out else ""))
with open(os.path.join(tmp, "unmapped.txt"), "w") as fh:
    fh.write("\n".join(unmapped) + ("\n" if unmapped else ""))
for p in problems:
    print("PROBLEM: " + p, file=sys.stderr)
sys.exit(1 if problems else 0)
PY

cat > "$TMP/eval_cluster.py" <<'PY'
import json
import os
import sys

tmp, writers_raw, cronwriters_raw, prefix, mode = sys.argv[1:6]
writers = set(writers_raw.split())
cronwriters = set(cronwriters_raw.split())
FRESH = (mode == "fresh")
SYSTEM_NS = "kube-system"
KNOWN_OWNERS = {"Job", "ReplicaSet", "StatefulSet", "Deployment", "DaemonSet"}


def load(name):
    with open(os.path.join(tmp, name)) as fh:
        return json.load(fh).get("items") or []


def ns_name(obj):
    m = obj.get("metadata") or {}
    return "%s/%s" % (m.get("namespace", ""), m.get("name", ""))


reasons = []


def refuse(msg):
    reasons.append(msg)


# Applications / ApplicationSets: automated present and not null => enabled (`automated: {}` included).
for app in load("applications.json"):
    sp = (app.get("spec") or {}).get("syncPolicy") or {}
    if "automated" in sp and sp["automated"] is not None:
        refuse("Application %s has automated sync enabled (automated=%r)" % (ns_name(app), sp["automated"]))
for s in load("applicationsets.json"):
    sp = (((s.get("spec") or {}).get("template") or {}).get("spec") or {}).get("syncPolicy") or {}
    if "automated" in sp and sp["automated"] is not None:
        refuse("ApplicationSet %s template has automated sync enabled" % ns_name(s))

# Workloads. FRESH: vacuity outside kube-system. INVENTORY: writer Deployments/StatefulSets at 0 or absent.
for kind, fname in (("Deployment", "deployments.json"), ("StatefulSet", "statefulsets.json"),
                    ("DaemonSet", "daemonsets.json"), ("ReplicaSet", "replicasets.json")):
    for obj in load(fname):
        m = obj.get("metadata") or {}
        ns = m.get("namespace", "")
        key = ns_name(obj)
        if FRESH:
            if ns != SYSTEM_NS:
                refuse("%s %s exists outside %s — a fresh cluster must be vacuous there" % (kind, key, SYSTEM_NS))
            continue
        if kind in ("Deployment", "StatefulSet") and key in writers:
            spec = obj.get("spec") or {}
            status = obj.get("status") or {}
            r = spec.get("replicas")
            effective = 1 if r is None else r          # absent spec.replicas means 1 in Kubernetes
            sr = status.get("replicas")
            status_r = 0 if sr is None else sr
            if not isinstance(effective, int) or not isinstance(status_r, int) or effective > 0 or status_r > 0:
                refuse("%s %s (writer) has replicas spec=%r status=%r" % (kind, key, r, sr))

# Jobs. FRESH: any outside kube-system refuses. INVENTORY: verifiably inert everywhere.
jobs = {}
for j in load("jobs.json"):
    key = ns_name(j)
    m = j.get("metadata") or {}
    ns = m.get("namespace", "")
    if FRESH:
        if ns != SYSTEM_NS:
            refuse("Job %s exists outside %s — a fresh cluster must be vacuous there" % (key, SYSTEM_NS))
        continue
    jobs[key] = j
    status = j.get("status") or {}
    spec = j.get("spec") or {}
    active = status.get("active")
    conds = {c.get("type"): c.get("status") for c in (status.get("conditions") or []) if isinstance(c, dict)}
    complete = conds.get("Complete") == "True"
    failed = conds.get("Failed") == "True"
    suspend = spec.get("suspend") is True
    if active is not None and (not isinstance(active, int) or active > 0):
        refuse("Job %s has active=%r" % (key, active))
        continue
    if not (complete or failed or suspend):
        refuse("Job %s is not verifiably inert (no true Complete/Failed condition and not suspended)" % key)

# CronJobs. FRESH: any outside kube-system refuses. INVENTORY: CRONWRITERS must be suspend=true.
for cj in load("cronjobs.json"):
    key = ns_name(cj)
    m = cj.get("metadata") or {}
    ns = m.get("namespace", "")
    if FRESH:
        if ns != SYSTEM_NS:
            refuse("CronJob %s exists outside %s — a fresh cluster must be vacuous there" % (key, SYSTEM_NS))
        continue
    if key in cronwriters:
        suspend = (cj.get("spec") or {}).get("suspend")
        if suspend is not True:
            refuse("CronJob %s (CRONWRITER) is not suspended (suspend=%r)" % (key, suspend))

# ReplicaSets -> owning Deployment (MEDIUM-2: presence and Deployment-owner tracked separately).
rs_present = set()
rs_owner = {}
for rs in load("replicasets.json"):
    key = ns_name(rs)
    rs_present.add(key)
    owners = (rs.get("metadata") or {}).get("ownerReferences") or []
    dep = next((o.get("name") for o in owners if isinstance(o, dict) and o.get("kind") == "Deployment"), None)
    rs_owner[key] = dep

# Pods. FRESH: any pod outside kube-system refuses. INVENTORY: rigid ownership via ownerReferences.
for p in load("pods.json"):
    m = p.get("metadata") or {}
    key = ns_name(p)
    ns = m.get("namespace", "")
    labels = m.get("labels") or {}
    owners = m.get("ownerReferences") or []
    phase = (p.get("status") or {}).get("phase")
    nonterminal = phase not in ("Succeeded", "Failed")   # absent phase counts as unknown/non-terminal
    job_label = labels.get("job-name") or labels.get("batch.kubernetes.io/job-name")
    executor_label = labels.get("kubernetes_executor") == "True"

    if FRESH:
        if ns != SYSTEM_NS:
            refuse("pod %s exists outside %s (phase=%r) — a fresh cluster must be vacuous there" % (key, SYSTEM_NS, phase))
        continue

    if len(owners) > 1:
        refuse("pod %s has %d ownerReferences — conflicting ownership (rigid schema)" % (key, len(owners)))
        continue
    owner = owners[0] if owners else None
    okind = owner.get("kind") if isinstance(owner, dict) else None
    oname = owner.get("name") if isinstance(owner, dict) else None

    if okind == "Job":
        if job_label and job_label != oname:
            refuse("pod %s has conflicting Job ownership (ownerReference %s vs label %s)" % (key, oname, job_label))
            continue
        jkey = "%s/%s" % (ns, oname)
        if jkey not in jobs:
            if nonterminal:
                refuse("pod %s is an orphan Job pod (Job %s not in the Jobs listing) and non-terminal (phase=%r)" % (key, jkey, phase))
            continue
        if nonterminal:
            refuse("pod %s of Job %s is non-terminal (phase=%r)" % (key, jkey, phase))
        continue
    if job_label:
        refuse("pod %s carries a job-name label (%s) but has no Job ownerReference — ownership unknown (conservative refuse)" % (key, job_label))
        continue
    if okind == "ReplicaSet":
        rskey = "%s/%s" % (ns, oname)
        if rskey not in rs_present:
            if nonterminal:
                refuse("pod %s is owned by ReplicaSet %s which is NOT in the ReplicaSet listing — ownership unknown (MEDIUM-2)" % (key, rskey))
            continue
        dep = rs_owner.get(rskey)
        if dep is None:
            if nonterminal:
                refuse("pod %s is owned by ReplicaSet %s which has no Deployment ownerReference — ownership unknown (MEDIUM-2)" % (key, rskey))
            continue
        if "%s/%s" % (ns, dep) in writers:
            if nonterminal:
                refuse("pod %s belongs to writer Deployment %s/%s and is non-terminal (phase=%r)" % (key, ns, dep, phase))
            continue
        if ns == "airflow" or executor_label:
            if nonterminal:
                refuse("pod %s is in airflow/executor scope and non-terminal (phase=%r)" % (key, phase))
        continue
    if okind in ("StatefulSet", "Deployment", "DaemonSet"):
        if "%s/%s" % (ns, oname) in writers:
            if nonterminal:
                refuse("pod %s belongs to writer %s %s/%s and is non-terminal (phase=%r)" % (key, okind, ns, oname, phase))
            continue
        if ns == "airflow" or executor_label:
            if nonterminal:
                refuse("pod %s is in airflow/executor scope and non-terminal (phase=%r)" % (key, phase))
        continue
    if okind is not None and okind not in KNOWN_OWNERS:
        if ns != SYSTEM_NS:
            refuse("pod %s has unknown owner kind %r outside %s — ownership unknown (conservative refuse)" % (key, okind, SYSTEM_NS))
        continue
    # bare pod (no ownerReferences)
    if ns == "airflow" or executor_label:
        if nonterminal:
            refuse("pod %s is in airflow/executor scope and non-terminal (phase=%r)" % (key, phase))
        continue
    if ns != SYSTEM_NS and nonterminal:
        refuse("pod %s has no ownerReferences (ownership unknown) and is non-terminal outside %s (phase=%r)" % (key, SYSTEM_NS, phase))
        continue
    # Normal workload pod (Argo CD / ESO / Postgres / system): no Job indication, not a writer, not airflow.

for r in reasons:
    print("%s: %s" % (prefix, r))
sys.exit(1 if reasons else 0)
PY

# mlflow_cluster_reasons: echoes why mlflow is required on THIS cluster (empty = not required); rc=1 on API
# error or unexpected response. Mirrors scripts/restore-databases.sh's detection EXACTLY (same commands,
# same jsonpath/--ignore-not-found, response must be '' or 'mlflow', anything else refuses), with namespace
# guards so a pre-bootstrap cluster without those namespaces is a clean "absent" while an API error still
# refuses. Presence-based (like the restore): a Deployment at 0 replicas still counts.
mlflow_cluster_reasons() {
  local reasons="" argocd_ns mlflow_ns mlflow_app mlflow_dep
  if ! argocd_ns=$(kubectl get namespace argocd --ignore-not-found -o jsonpath='{.metadata.name}' 2>/dev/null); then
    echo "cannot read namespace argocd (API error) while evaluating the mlflow condition" >&2; return 1
  fi
  if [ "$argocd_ns" = "argocd" ]; then
    if ! mlflow_app=$(kubectl -n argocd get application mlflow --ignore-not-found -o jsonpath='{.metadata.name}' 2>/dev/null); then
      echo "cannot read the mlflow Application (API error) while evaluating the mlflow condition" >&2; return 1
    fi
    case "$mlflow_app" in
      '') ;;
      mlflow) reasons="Application mlflow present in argocd" ;;
      *) echo "unexpected mlflow Application response: $mlflow_app — refusing (fail-closed)" >&2; return 1 ;;
    esac
  fi
  if ! mlflow_ns=$(kubectl get namespace mlflow --ignore-not-found -o jsonpath='{.metadata.name}' 2>/dev/null); then
    echo "cannot read namespace mlflow (API error) while evaluating the mlflow condition" >&2; return 1
  fi
  if [ "$mlflow_ns" = "mlflow" ]; then
    if ! mlflow_dep=$(kubectl -n mlflow get deployment mlflow --ignore-not-found -o jsonpath='{.metadata.name}' 2>/dev/null); then
      echo "cannot read the mlflow Deployment (API error) while evaluating the mlflow condition" >&2; return 1
    fi
    case "$mlflow_dep" in
      '') ;;
      mlflow) reasons="${reasons:+$reasons; }Deployment mlflow present in namespace mlflow" ;;
      *) echo "unexpected mlflow Deployment response: $mlflow_dep — refusing (fail-closed)" >&2; return 1 ;;
    esac
  fi
  printf '%s' "$reasons"
  return 0
}

# ---------------------------------------------------------------- local renders (before any mutation)
step "render: paused applications for environment '$ENVIRONMENT'"
kubectl kustomize "$ROOT/platform/k8s/bootstrap-paused/$ENVIRONMENT" > "$TMP/apps-paused.yaml" \
  || fail "kustomize render of platform/k8s/bootstrap-paused/$ENVIRONMENT failed"
grep -q '^kind: Application$' "$TMP/apps-paused.yaml" || fail "the paused render contains no Application"
if grep -q '^[[:space:]]*automated:' "$TMP/apps-paused.yaml"; then
  fail "the paused render still contains 'automated:' — refusing (fail-closed)"
fi

# root-app.yaml is a file outside the kustomization root, so it is rendered through a temporary kustomization
# with the same strategic-merge null patch (always derived from envs/<env>/root-app.yaml, never a copy in git).
mkdir -p "$TMP/root-render"
cp "$ROOT/envs/$ENVIRONMENT/root-app.yaml" "$TMP/root-render/root-app.yaml"
cat > "$TMP/root-render/kustomization.yaml" <<'EOF'
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - root-app.yaml
patches:
  - target:
      kind: Application
    patch: |-
      apiVersion: argoproj.io/v1alpha1
      kind: Application
      metadata:
        name: unused-paired-with-target
        namespace: argocd
      spec:
        syncPolicy:
          automated: null
EOF
kubectl kustomize "$TMP/root-render" > "$TMP/root-paused.yaml" \
  || fail "kustomize render of the paused root application failed"
grep -q '^  name: root$' "$TMP/root-paused.yaml" || fail "the paused root render is not named 'root'"
if grep -q '^[[:space:]]*automated:' "$TMP/root-paused.yaml"; then
  fail "the paused root render still contains 'automated:' — refusing (fail-closed)"
fi
# kustomize does not end its output with '---', so the separator between the two renders is added explicitly.
{ cat "$TMP/apps-paused.yaml"; echo '---'; cat "$TMP/root-paused.yaml"; } > "$TMP/paused-all.yaml"
N_APPS=$(grep -c '^kind: Application$' "$TMP/paused-all.yaml" || true)
N_SETS=$(grep -c '^kind: ApplicationSet$' "$TMP/paused-all.yaml" || true)
N_PROJS=$(grep -c '^kind: AppProject$' "$TMP/paused-all.yaml" || true)

# ---------------------------------------------------------------- listing collection + evaluation
ARGOCD_PRESENT=0
collect_listings() { # <label>
  local label="$1" argocd_ns
  kubectl get pods --all-namespaces -o json > "$TMP/pods.json" 2>/dev/null \
    || { echo "$label: cannot list pods (API error)" >&2; return 1; }
  kubectl get jobs --all-namespaces -o json > "$TMP/jobs.json" 2>/dev/null \
    || { echo "$label: cannot list Jobs (API error)" >&2; return 1; }
  kubectl get replicasets --all-namespaces -o json > "$TMP/replicasets.json" 2>/dev/null \
    || { echo "$label: cannot list ReplicaSets (API error)" >&2; return 1; }
  kubectl get deployments --all-namespaces -o json > "$TMP/deployments.json" 2>/dev/null \
    || { echo "$label: cannot list Deployments (API error)" >&2; return 1; }
  kubectl get statefulsets --all-namespaces -o json > "$TMP/statefulsets.json" 2>/dev/null \
    || { echo "$label: cannot list StatefulSets (API error)" >&2; return 1; }
  kubectl get daemonsets --all-namespaces -o json > "$TMP/daemonsets.json" 2>/dev/null \
    || { echo "$label: cannot list DaemonSets (API error)" >&2; return 1; }
  kubectl get cronjobs --all-namespaces -o json > "$TMP/cronjobs.json" 2>/dev/null \
    || { echo "$label: cannot list CronJobs (API error)" >&2; return 1; }
  if ! argocd_ns=$(kubectl get namespace argocd --ignore-not-found -o jsonpath='{.metadata.name}' 2>/dev/null); then
    echo "$label: cannot read namespace argocd (API error)" >&2; return 1
  fi
  if [ -n "$argocd_ns" ]; then
    ARGOCD_PRESENT=1
    kubectl -n argocd get applications -o json > "$TMP/applications.json" 2>/dev/null \
      || { echo "$label: cannot list Applications (API error or CRD missing)" >&2; return 1; }
    kubectl -n argocd get applicationsets -o json > "$TMP/applicationsets.json" 2>/dev/null \
      || { echo "$label: cannot list ApplicationSets (API error or CRD missing)" >&2; return 1; }
  else
    ARGOCD_PRESENT=0
    echo '{"items": []}' > "$TMP/applications.json"
    echo '{"items": []}' > "$TMP/applicationsets.json"
  fi
  return 0
}

eval_cluster_state() { # <label> <prefix> [fresh|inventory|auto]: prints findings; rc=1 on any finding/API error
  local label="$1" prefix="$2" mode="${3:-auto}"
  collect_listings "$label" || return 1
  if [ "$mode" = auto ]; then
    if [ "${ARGOCD_PRESENT:-0}" = 1 ]; then mode=inventory; else mode=fresh; fi
  fi
  python3 "$TMP/eval_cluster.py" "$TMP" "$WRITERS" "$CRONWRITERS" "$prefix" "$mode"
}

# ---------------------------------------------------------------- identity + PRE-MUTATION GUARD (read-only)
current=$(kubectl config current-context 2>/dev/null) || fail "cannot read the current kubectl context (cluster unreachable?)"
[ "$current" = "$CONTEXT" ] || fail "current context '$current' != declared --context '$CONTEXT'; refusing (fail-closed)"
node=$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}' 2>/dev/null) || fail "cluster unreachable via KUBECONFIG=$KUBECONFIG"
echo "target: environment=$ENVIRONMENT context=$current node=$node KUBECONFIG=$KUBECONFIG" >&2

step "pre-mutation guard: prove the cluster quiescent (structured JSON + ownerReferences; zero mutations before this passes)"
if ! guard_out=$(eval_cluster_state "guard" "REFUSE" auto); then
  if [ "${ARGOCD_PRESENT:-0}" = 1 ]; then
    GUARD_SCOPE="quiescent w.r.t. the derived inventory (retry mode)"
  else
    GUARD_SCOPE="fresh-cluster vacuity outside kube-system"
  fi
  fail "REFUSED: pre-mutation guard did not prove the cluster $GUARD_SCOPE — NOTHING was mutated.
${guard_out:-(API error while listing; see the error message above)}
This script only bootstraps EMPTY clusters. Resolve the findings above and re-run."
fi

# ---------------------------------------------------------------- mlflow condition (v4: conditional per cluster)
# Mirrors scripts/restore-databases.sh: mlflow/mlflow is required iff Application mlflow exists in argocd OR
# Deployment mlflow exists in namespace mlflow (presence-based, paused apps count). The paused-render
# prediction stands in for the Application this script's own step 2 registers (the banner only prints if
# step 2 fully succeeded, so the prediction is exact; restore-databases.sh itself counts a paused bootstrap
# as enabling mlflow). Cluster reads mirror the restore's detection commands exactly (namespace-guarded:
# verifiably absent namespace = clean absent; API error or unexpected response = refuse).
MLFLOW_REASONS=""
if awk '
  /^---$/ { if (kind == "Application" && name == "mlflow") found = 1; kind = ""; name = ""; next }
  /^kind: / { kind = $2 }
  /^  name: / { name = $2 }
  END { if (kind == "Application" && name == "mlflow") found = 1; exit(found ? 0 : 1) }' "$TMP/paused-all.yaml"; then
  MLFLOW_REASONS="Application mlflow in paused render"
fi
if ! MLFLOW_CLUSTER=$(mlflow_cluster_reasons); then
  fail "the mlflow condition could not be evaluated (see the error above) — refusing (fail-closed)"
fi
if [ -n "$MLFLOW_CLUSTER" ]; then
  MLFLOW_REASONS="${MLFLOW_REASONS:+$MLFLOW_REASONS; }$MLFLOW_CLUSTER"
fi
if [ -n "$MLFLOW_REASONS" ]; then
  echo "mlflow condition: MLFLOW_REQUIRED=yes ($MLFLOW_REASONS)"
  printf '%s\n' "mlflow/mlflow" >> "$TMP/required.txt"
else
  echo "mlflow condition: MLFLOW_REQUIRED=no (no Application/Deployment mlflow — the restore skips mlflow explicitly in this environment)"
fi
sort -u "$TMP/required.txt" -o "$TMP/required.txt"
N_REQUIRED=$(wc -l < "$TMP/required.txt" | tr -d ' ')

# ---------------------------------------------------------------- restore-secret mapping (MEDIUM-3)
# Map every required secret to its ExternalSecret manifest (only kind: ExternalSecret docs are extracted
# from the candidate roots; literal Secrets/workloads or duplicates refuse). A required secret with no
# manifest in this environment refuses PRE-MUTATION — the restore would fail on it.
: > "$TMP/candidates.txt"
for f in "$ROOT"/platform/k8s/secrets/*.yaml "$SECRET_STORE_DIR"/*.yaml "$ROOT"/projects/*/k8s/*/secrets.yaml; do
  [ -e "$f" ] && printf '%s\n' "$f" >> "$TMP/candidates.txt"
done
[ -s "$TMP/candidates.txt" ] || fail "no ExternalSecret candidate manifests found"
if ! map_err=$(python3 "$TMP/map_secrets.py" "$TMP" "$TMP/required.txt" "$TMP/candidates.txt" 2>&1); then
  fail "secret mapping failed (fail-closed): $map_err"
fi
if [ -s "$TMP/unmapped.txt" ]; then
  fail "required restore secret(s) with NO ExternalSecret manifest in environment '$ENVIRONMENT' — the restore would fail on them; refusing PRE-MUTATION (fail-closed):
$(sed 's/^/  - /' "$TMP/unmapped.txt")
Repo decision needed: add the missing ExternalSecret manifest for this environment or remove/conditionalize the requirement in the restore scripts."
fi
N_MAPPED=$(grep -c '^kind: ExternalSecret$' "$TMP/restore-secrets.yaml" || true)
[ "$N_MAPPED" -ge 1 ] || fail "no ExternalSecret docs mapped for the required secrets"

# ---------------------------------------------------------------- bounded waits (existence/ready only)
wait_secret() { # <namespace> <name> <hint>
  local ns="$1" name="$2" hint="$3" i
  for i in $(seq 1 "$WAIT_ATTEMPTS"); do
    if kubectl -n "$ns" get secret "$name" >/dev/null 2>&1; then
      echo "ok: secret $ns/$name present"
      return 0
    fi
    sleep "$WAIT_SLEEP"
  done
  echo "ERROR: secret $ns/$name did not appear within $((WAIT_ATTEMPTS * WAIT_SLEEP))s (or the API is failing)." >&2
  echo "  $hint" >&2
  return 1
}

wait_argo_api() {
  local i
  for i in $(seq 1 "$WAIT_ATTEMPTS"); do
    if kubectl -n argocd get applications >/dev/null 2>&1; then return 0; fi
    sleep "$WAIT_SLEEP"
  done
  echo "ERROR: the Argo CD API (applications.argoproj.io) did not answer within $((WAIT_ATTEMPTS * WAIT_SLEEP))s." >&2
  return 1
}

wait_postgres_ready() {
  local i r
  for i in $(seq 1 "$WAIT_ATTEMPTS"); do
    r=$(kubectl -n data get pod postgres-0 -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
    if [ "$r" = "True" ]; then
      echo "ok: pod data/postgres-0 Ready"
      return 0
    fi
    sleep "$WAIT_SLEEP"
  done
  echo "ERROR: pod data/postgres-0 not Ready within $((WAIT_ATTEMPTS * WAIT_SLEEP))s; see: kubectl -n data describe pod postgres-0" >&2
  return 1
}

# ---------------------------------------------------------------- verification helpers
verify_registered() {
  local out n reg_out
  if ! out=$(kubectl -n argocd get application root -o jsonpath='{.metadata.name}' 2>/dev/null); then
    fail "cannot read application root after the apply (API error) — bootstrap aborted (fail-closed)"
  fi
  [ "$out" = "root" ] || fail "application root was not registered — bootstrap aborted (fail-closed)"
  if ! out=$(kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null); then
    fail "cannot count the registered Applications — bootstrap aborted (fail-closed)"
  fi
  n=$(printf '%s\n' "$out" | awk 'NF {c++} END {print c + 0}')
  [ "$n" -ge 2 ] || fail "expected root plus child Applications, found $n — bootstrap aborted (fail-closed)"
  if ! reg_out=$(eval_cluster_state "verify_registered" "REGISTRATION CHECK FAILED" inventory); then
    printf '%s\n' "$reg_out" >&2
    fail "registration check failed (above) — bootstrap aborted (fail-closed)"
  fi
  echo "ok: root + $((n - 1)) child Applications and $N_SETS ApplicationSet(s) registered, all with automated sync REMOVED"
}

# Final fail-closed verification: structured evaluator (inventory mode) + root + mlflow re-check + coverage.
verify_paused() {
  local out verify_out s MLFLOW_NOW
  if ! out=$(kubectl -n argocd get application root -o jsonpath='{.metadata.name}' 2>/dev/null); then
    echo "NOT PAUSED: cannot read application root (API error)" >&2; return 1
  fi
  [ "$out" = "root" ] || { echo "NOT PAUSED: application root is missing" >&2; return 1; }
  if ! verify_out=$(eval_cluster_state "verify" "NOT PAUSED" inventory); then
    printf '%s\n' "$verify_out" >&2
    echo "NOT PAUSED: structured evaluation found writing activity or unknown state (findings above)" >&2
    return 1
  fi
  # v4: re-check the mlflow condition at verification time — the restore re-detects at restore time, so the
  # banner must not print if mlflow became required during the bootstrap without coverage.
  if ! MLFLOW_NOW=$(mlflow_cluster_reasons); then
    echo "NOT PAUSED: cannot re-evaluate the mlflow condition (API error — see above)" >&2; return 1
  fi
  if [ -n "$MLFLOW_NOW" ] && ! grep -qx 'mlflow/mlflow' "$TMP/required.txt"; then
    echo "NOT PAUSED: mlflow became required during the bootstrap ($MLFLOW_NOW) but mlflow/mlflow is not covered" >&2
    return 1
  fi
  # MEDIUM-3 coverage: every secret the restore flow waits for must exist (existence only, never values).
  while IFS= read -r s; do
    [ -n "$s" ] || continue
    if ! kubectl -n "${s%/*}" get secret "${s#*/}" >/dev/null 2>&1; then
      echo "NOT PAUSED: coverage check failed — required restore secret $s is missing or unreadable" >&2
      return 1
    fi
  done < "$TMP/required.txt"
  return 0
}

# ---------------------------------------------------------------- dry-run plan
if [ "$APPLY" = 0 ]; then
  cat <<EOF
DRY-RUN plan for environment '$ENVIRONMENT' (context '$CONTEXT', node '$node') — NO mutation will be performed:
  0. pre-mutation structured guard (JSON listings + ownerReferences; fresh vacuity outside kube-system, or
     inventory rules on retry) — already evaluated above: PASSED; zero mutations before it passes
     mlflow condition: $([ -n "$MLFLOW_REASONS" ] && echo "MLFLOW_REQUIRED=yes ($MLFLOW_REASONS)" || echo "MLFLOW_REQUIRED=no (restore skips mlflow here)")
  1. $ROOT/scripts/install-argocd.sh           (Argo CD chart + platform/argocd/values.yaml + bootstrap AppProject)
  2. kubectl apply -f <paused render>          ($N_APPS Applications incl. root, $N_SETS ApplicationSet(s), $N_PROJS AppProjects; automated sync REMOVED everywhere)
  3. kubectl apply -f platform/k8s/00-namespaces.yaml
  4. helm upgrade --install external-secrets external-secrets/external-secrets --version $ESO_VERSION --namespace external-secrets --create-namespace -f <valuesObject of platform/argocd/apps/external-secrets.yaml> --wait --timeout 8m   (repo: $ESO_REPO, image: $ESO_IMAGE_TAG)
  5. $([ "$ENVIRONMENT" = local ] && echo "wait secret $ESO_ZERO_NS/$ESO_ZERO_NAME (derived from scripts/eso-local-key.sh, cross-checked against every secretRef; run it first)" || echo "oracle: instance principal (validated in the ClusterSecretStore), no secret zero") ; kubectl apply -f $SECRET_STORE ; kubectl apply -f <mapped restore ExternalSecrets: $N_MAPPED docs covering all $N_REQUIRED required secrets>
  6. bounded wait ($WAIT_ATTEMPTS x ${WAIT_SLEEP}s) for ALL $N_REQUIRED required restore secrets: $(tr '\n' ' ' < "$TMP/required.txt") (existence only; no value is read or printed)
  7. kubectl apply -f platform/k8s/postgres/priorityclass.yaml + postgres.yaml ; bounded wait for pod data/postgres-0 Ready
  8. final fail-closed verification: structured evaluator (inventory) + root + mlflow re-check + COVERAGE (every required secret exists) — the PAUSED banner only after all pass
NOT provisioned (paused or absent): ingest/writer, ingest/collector, Airflow scheduler/api-server/dag-processor/task pods, lakeFS, SeaweedFS, superset, openmetadata, mlflow (unless the condition requires its secret), despesas-api, backup/pg-backup, backup/lake-sync, lakefs-gc, restore drills, ingress, monitoring. No Deployment/Job/CronJob is applied.
DRY-RUN: no mutation performed. Re-run with --apply to execute.
EOF
  exit 0
fi

# ---------------------------------------------------------------- apply mode
step "1/8 install Argo CD (scripts/install-argocd.sh)"
"$ROOT/scripts/install-argocd.sh" || fail "install-argocd.sh failed — bootstrap aborted (fail-closed); verify the cluster state before proceeding"
wait_argo_api || fail "the Argo CD API did not come up — bootstrap aborted (fail-closed); verify the cluster state before proceeding"

step "2/8 register root + AppProjects + Applications + ApplicationSets with automated sync REMOVED"
kubectl apply -f "$TMP/paused-all.yaml" >/dev/null || fail "apply of the paused render failed — bootstrap aborted (fail-closed); verify the cluster state before proceeding"
verify_registered

step "3/8 namespaces (platform/k8s/00-namespaces.yaml; creates no pod)"
kubectl apply -f "$ROOT/platform/k8s/00-namespaces.yaml" >/dev/null || fail "apply of the namespaces failed — bootstrap aborted (fail-closed); verify the cluster state before proceeding"

step "4/8 External Secrets Operator (chart $ESO_VERSION, image $ESO_IMAGE_TAG, values derived from platform/argocd/apps/external-secrets.yaml)"
helm repo add external-secrets "$ESO_REPO" >/dev/null 2>&1 || true
helm repo update external-secrets >/dev/null || fail "helm repo update external-secrets failed — bootstrap aborted (fail-closed); verify the cluster state before proceeding"
helm upgrade --install external-secrets external-secrets/external-secrets --version "$ESO_VERSION" \
  --namespace external-secrets --create-namespace -f "$TMP/eso-values.yaml" --wait --timeout 8m >/dev/null \
  || fail "helm install of external-secrets failed — bootstrap aborted (fail-closed); verify the cluster state before proceeding"

step "5/8 secret zero (local only, derived + cross-checked) + ClusterSecretStore + mapped restore ExternalSecrets ($N_MAPPED docs / $N_REQUIRED required secrets)"
if [ "$ENVIRONMENT" = local ]; then
  wait_secret "$ESO_ZERO_NS" "$ESO_ZERO_NAME" "run scripts/eso-local-key.sh first (secret zero, read from ~/.oci/eso-reader/ and never printed)" \
    || fail "secret $ESO_ZERO_NS/$ESO_ZERO_NAME missing — bootstrap aborted (fail-closed); verify the cluster state before proceeding"
else
  echo "oracle: instance principal (validated) — no secret zero to wait for"
fi
kubectl apply -f "$SECRET_STORE" >/dev/null \
  || fail "apply of the ClusterSecretStore failed — bootstrap aborted (fail-closed); verify the cluster state before proceeding"
kubectl apply -f "$TMP/restore-secrets.yaml" >/dev/null \
  || fail "apply of the mapped restore ExternalSecrets failed — bootstrap aborted (fail-closed); verify the cluster state before proceeding"

step "6/8 bounded wait for ALL $N_REQUIRED required restore secrets (existence only; values are never read, printed or put in argv)"
while IFS= read -r s; do
  [ -n "$s" ] || continue
  wait_secret "${s%/*}" "${s#*/}" "check the vault (scripts/vault-seed.sh) and: kubectl -n ${s%/*} describe externalsecret ${s#*/}" \
    || fail "required restore secret $s missing — bootstrap aborted (fail-closed); verify the cluster state before proceeding"
done < "$TMP/required.txt"

step "7/8 Postgres only (platform/k8s/postgres; NO writer, NO lakeFS, NO SeaweedFS)"
kubectl apply -f "$ROOT/platform/k8s/postgres/priorityclass.yaml" >/dev/null || fail "apply of the PriorityClass failed — bootstrap aborted (fail-closed); verify the cluster state before proceeding"
kubectl apply -f "$ROOT/platform/k8s/postgres/postgres.yaml" >/dev/null || fail "apply of Postgres failed — bootstrap aborted (fail-closed); verify the cluster state before proceeding"
wait_postgres_ready || fail "Postgres did not become Ready — bootstrap aborted (fail-closed); verify the cluster state before proceeding"

step "8/8 final fail-closed verification (structured evaluator + root + mlflow re-check + restore-secret coverage)"
verify_paused || fail "final verification FAILED — bootstrap aborted (fail-closed); verify the cluster state before proceeding — do NOT restore"

cat <<EOF
STATE: PAUSED — no automated sync anywhere (root included), no active writer Job or writer pod, no writer workload above 0, no unsuspended CRONWRITER, and all $N_REQUIRED restore-required secrets present (coverage verified; mlflow condition: $([ -n "$MLFLOW_REASONS" ] && echo "required — $MLFLOW_REASONS" || echo "not required in this environment")). Postgres and ESO are up (their pods are legitimate and were not confused with Job pods); everything else is registered but NOT synced.
Next steps (see docs/runbook.md, only after independent review and an authorised drill):
  ./scripts/restore-mode.sh on     # records the state; everything is already paused, so it changes nothing else
  ./scripts/restore-mode.sh check  # must pass before any restore
  ... restore the databases and the lake per the runbook ...
  ./scripts/restore-mode.sh off    # ONLY after the restore; this script never runs off and never restores
WARNING: the existence of this script does NOT unblock the empty-cluster rebuild — it stays BLOCKED until
independent review and an authorised real drill (docs/bootstrap-paused-design.md).
EOF
