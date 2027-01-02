# Runbook: what to do when

Every command assumes `KUBECONFIG` points at the right cluster (`~/.kube/oracle.yaml` for Oracle; the scripts default
to the local Lima cluster).

## Deploy a change
1. Commit to `main`. The local cluster applies it (Argo CD, ~3 min).
2. Check it there: `kubectl -n argocd get applications` (all Synced/Healthy) and the thing you changed.
3. Promote it to Oracle: `./scripts/promote-oracle.sh` (fast-forwards the `oracle` branch; refuses anything else).

## Deploy new project code (images)
1. The project's CI publishes `ghcr.io/elwarrior100/modbus-*:<sha>` (tests and a Trivy scan must pass).
2. In this repository, set that SHA in `projects/modbus/k8s/*` (ingest, ot) and, for the pipelines, in
   `platform/airflow/values.yaml` (both `MODBUS_PIPELINES_IMAGE` and the DAG bundle `tracking_ref`, in one commit).
3. Deploy as above (local first, then promote).
4. A new signal or node (ot-edge publishes more) goes in TWO commits: first ingest + pipelines (the writer's G1
   `nodes.yaml` and the silver catalog must know it, or the batches are rejected and the silver fails), then ot-edge.
   Promote them to Oracle the same way, one after the other (2026-11-22, ADR-019 of the project).
5. Before promoting a new image to Oracle, pull it first so the switch is seconds, not minutes (a 685 MiB pull took
   ~13 min): a throwaway pod in the namespace with that image and `command: ["true"]`, then delete it. On 22-11 the
   ot-edge switch went from 6 min of missing data (local, no pre-pull) to 16 s.

## Ingestion and silver timing (2026-11-22, ADR-020 of the project)
- The writer closes a batch every **15 min** (`BATCH_AGE_S=900`) or at 20,000 rows (`BATCH_ROWS`, only reached when
  catching up): one lakeFS commit + merge per batch. lakeFS keeps every commit's metadata forever (~80% of the lake),
  so fewer commits = less growth. Do not lower it without re-reading ADR-020.
- The silver of hour H runs at **H+1:25** (`silver_hourly`, `25 * * * *`): the last batch of hour H reaches bronze by
  ~H+1:15, so there are ~10 min of margin. Writer age and DAG minute change together, in one commit.
- If bronze of an hour arrives after its silver ran (writer stopped, catching up): the alarm "silver hours missing or
  late" fires two hours later; clear that hour's `silver_hourly` run in Airflow (delete a leftover
  `silver-<dt>-<hh>` branch first). Changing the DAG minute re-runs the last hour once: harmless (idempotent).
- A gate-refused hour that will NOT be re-run (a real hole, e.g. after a pause): add it to `SILVER_ACCEPTED_GAPS` in
  `envs/oracle/ops/silver-freshness.yaml`, or the alarm repeats for 48 h.

## The Oracle VM rebooted
- Nothing to do in principle: the kubelet stops pods gracefully (90 s) and everything comes back.
- Check: `kubectl get pods -A` (old pods show `Error`: they are the ones stopped by the shutdown; delete them with
  `kubectl delete pods -A --field-selector=status.phase=Failed`), Postgres log says `database system was shut down`
  (clean), the writer logs `exportado` again.

## The Airflow scheduler crash-loops after a reboot (seen with Airflow 3.2.2)
Symptom: `airflow-scheduler` in CrashLoopBackOff, log ends in `adopt_or_reset_orphaned_tasks` ...
`DetachedInstanceError`. Cause: a task was running when the node stopped; on start the scheduler tries to adopt that
orphan and crashes while logging it.
1. Find it: in the airflow database, `select run_id, task_id from task_instance where state = 'running'` whose
   `queued_by_job_id` is a failed scheduler job.
2. Mark it failed through the API (the CLI `tasks clear` does not touch a "running" task):
   `PATCH /api/v2/dags/<dag>/dagRuns/<run>/taskInstances/<task>` with `{"new_state": "failed"}` (admin login from the
   `airflow-admin` Secret), or "Mark as failed" in the UI if the API server is up.
3. Delete the scheduler pod; then `airflow tasks clear` that hour so it runs again.
Seen on 2026-11-14 after the graceful-shutdown reboot test. Check newer Airflow releases for a fix.

## lakeFS main is unreadable (a commit points at a missing object)
Every script defaults to the LOCAL cluster: export `KUBECONFIG=~/.kube/oracle.yaml` first when this is Oracle.
1. Stop new writes: pause `silver_hourly` in Airflow. Scaling the writer to 0 is undone by Argo CD (self-heal) unless
   its application's auto-sync is off; leaving it running is harmless (it cannot write while main is unreadable).
   Practised on the local cluster on 2026-11-21 (`main` lost its newest metarange after an unclean VM stop).
2. Find the last readable commit of `main` (lakeFS UI, commits of `main`: open the newest ones until a file reads).
   Note its time T: every merge after it will be dropped.
3. Remove `main`'s branch protection (lakeFS UI: repository settings, branches), then hard-reset it:
   `PUT /api/v1/repositories/industrial-lake/branches/main/hard_reset?ref=<commit id>` (lakeFS API hardResetBranch) (admin key, port-forward to
   `svc/lakefs` 8000; pass the key in a curl config file, never as an argument). Branch protection is
   `GET/PUT .../settings/branch_protection`, and the PUT needs the `If-Match: <ETag>` of the GET. `scripts/lakefs-repo.sh`
   does NOT reset anything: it only re-creates the protection (`./scripts/lakefs-repo.sh industrial-lake lake`).
4. Re-export what was dropped: batches exported after T are still in the spool if newer than 7 days (spool retention).
   Set them back to pending, e.g. `UPDATE batches SET state='pending' WHERE state='exported' AND seq > <seq of the
   first batch after T>;` (find it from the batch ids in the dropped commits' metadata). Older batches are no longer
   in the spool: re-merge their `etl-*` branch if it still exists (pruned after 7 days), else restore the lake
   (section "Restore the lake"). The dropped batches' own `etl-<batch>` branches point at the broken commit and
   CANNOT be deleted (410): hard-reset each to `main` instead, or the writer reuses it and blocks on it (one stuck batch
   blocks every batch after it).
5. Scale the writer to 1, unpause silver; the "silver hours missing or late" alarm lists the hours to re-run (clear
   them in Airflow; delete a leftover `silver-<dt>-<hh>` branch first). Then reconcile (project: `tests/phase3/run.sh`).

## The VM is lost entirely (rebuild from git + Terraform + backups)
**Blocked on 2026-12-28: the paused bootstrap exists and passed independent offline review, but has NOT had an
 authorized real drill. Do not execute steps 1–3 or create a replacement VM until that drill succeeds.** The steps
 are kept as operational context, not as an approved runbook.
Order matters; every step is from the repositories, the vault and Object Storage. Nothing on the old disk is needed.
1. `cd terraform/oracle && terraform apply`: a new VM (new OCID; the dynamic group, its policies and the alarms
   follow it). It has no open port (network.tf), so the first login is through the OCI console: instance, "Console
   connection" (serial console), or Cloud Shell with a temporary security-list rule for port 22 from Cloud Shell's
   address, removed right after.
2. On the VM: install Tailscale and join with a one-time auth key from the Tailscale admin console, tagged
   `tag:platform` (`sudo tailscale up --auth-key=... --advertise-tags=tag:platform --hostname=platform-oracle`). In
   the console, disable key expiry for it. Its Tailscale IP changes: update `100.108.9.15` in
   `envs/oracle/ingress/ingresses.yaml`, `envs/oracle/apps/ingress.yaml`, `scripts/ui.sh` and this runbook (grep for it).
3. From the Mac: `./envs/oracle/bootstrap-vm.sh` (kubelet settings, swap, k3s, Tailscale Services), then
   `export KUBECONFIG=~/.kube/oracle.yaml` for EVERY step below (the scripts default to the local cluster).
4. **STOP — automated rebuild on an empty cluster remains blocked (2026-12-28 review).** Do NOT run the old sequence
   `install-argocd.sh` → `kubectl apply -f envs/oracle/root-app.yaml` → `wait-secrets.sh` → `restore-mode.sh on`.
   The root Application has automated prune/selfHeal and can create writer/Airflow Applications before `on` pauses
   them. `scripts/bootstrap-empty-cluster-paused.sh` and `platform/k8s/bootstrap-paused/{local,oracle}` now implement
   the paused alternative (dry-run by default), with 53 offline scenarios and independent review; see
   `docs/bootstrap-paused-design.md`. This is NOT drill evidence: Argo CD/ApplicationSet runtime behavior, adoption
   after `off`, SeaweedFS/lakeFS bring-up and system-namespace assumptions still require an authorized drill on a
   disposable cluster (never the Oracle production VM). Until that drill and an updated approval, no empty-cluster
   rebuild is authorized.
5. **Existing cluster only:** run `./scripts/restore-mode.sh on` and require `./scripts/restore-mode.sh check` to
   pass before any restore. Download the newest COMPLETE dump set (`_COMPLETE`) from `platform-backups` into a folder,
   then `./scripts/restore-databases.sh <folder>`. The globals filter emits ONLY locally generated `DO … CREATE ROLE`
   blocks for validated plain names; every other source statement (ALTER/SET/GRANT/DO and all psql meta-commands)
   is dropped. Covered roles get LOGIN and the target password from the bootstraps. MLflow is detected BEFORE any
   mutation: an Application or Deployment named `mlflow` makes `wait_secret mlflow mlflow` mandatory immediately
   (before staging, roles or DROP), followed later only by its Postgres `ensure_pg_role` + `REVOKE ... FROM PUBLIC`;
   when both are absent (current Oracle), the step is skipped explicitly. An API error, unexpected response or
   missing required secret refuses before any restore mutation. The restore never calls `mlflow-bootstrap.sh --apply`
   (which would restart SeaweedFS). A missing role not covered by a bootstrap stays NOLOGIN and needs an explicit
   target bootstrap/GRANT. Each database is dropped `WITH (FORCE)` and
   recreated by `pg_restore --create`. Restore the lake objects (section "Restore the lake"), then run
   `./scripts/restore-mode.sh off` and check every alarm returns to OK.
   **restore-mode semantics (2026-12-27 hardening).** `on` records the CronJobs it suspends in
   `restore-mode-suspended-cronjobs` and those already suspended beforehand in
   `restore-mode-pre-suspended-cronjobs`, next to the first KUBECONFIG path. After Argo CD is healthy, `off`
   re-applies `suspend=true` to every pre-suspended CronJob (git may have reset it to false) and resumes ONLY the
   main-recorded ones; the pre-suspended record has priority, including on a repeated `on`. Without the main file
   `off` REFUSES and changes nothing, so run it from the same machine/KUBECONFIG as `on`. The main record is removed
   first and the PRE record second: failure of the second leaves the main file absent and the next `off` refuses.
   Rollback uses in-memory snapshots of BOTH records. `check` rejects every nonterminal or orphaned Job pod and every
   `active>0`/invalid count; `active=0` alone is not proof. A Job passes only with no nonterminal pods AND either a
   true Complete/Failed condition OR `spec.suspend=true`; succeeded/failed counts are not proof. A CronJob that must
   remain suspended across a manual resume still needs `suspend: true` in its git manifest.
Cost traps in a rebuild (zero cost: check each before `terraform apply`):
- The lost VM's boot volume is KEPT by default when an instance is terminated in the console. Old 100 GB + new 100 GB
  is exactly the free 200 GB, with no room left: delete the orphan (or reuse it as the new boot volume, or restore
  from the weekly backup) before creating the new VM.
- The cost guard runs ON the VM: while it is down there is no automatic kill-switch, only the budget emails.
- If the cost guard had tripped, the quota `cost-guard-zero` zeroes compute and block storage and the new VM cannot be
  created: run `scripts/cost-guard-resume.sh` first.
- `imports.tf` adopts the VM in `instance_ocid`: with the VM gone, point it at nothing (remove that import block for
  the rebuild only) and READ the plan: it must create exactly one instance. Never `apply` a plan with two.
- The private IP 10.0.0.43 is pinned (main.tf): if the old VM still exists (stopped, not terminated), the new one
  cannot take it. Terminate the old one first.

If the vault itself is lost, the Secrets cannot be recreated: lakeFS's `AUTH_ENCRYPT_SECRET_KEY` in particular is
needed to read the restored lakeFS database. Keep an offline copy of the vault secrets (`scripts/vault-get.sh`) in a
password manager.

## An alarm email arrived (OCI Notifications, topic platform-alerts)
| Alarm | First look |
|---|---|
| VM not reporting | `ssh ubuntu@platform-oracle`; if no answer, OCI console: instance state, serial console |
| CPU > 90% / memory > 92% | Grafana (`http://grafana.100.108.9.15.sslip.io`, or `./scripts/ui.sh` :3000), "Kubernetes / Compute Resources / Namespace"; `kubectl top pods -A` |
| no successful backup in 24 h (job age above 26 h) | `kubectl -n backup get jobs`; logs of the newest `pg-backup` job; `kubectl -n ops logs` of the newest `job-freshness` job shows every job's age |
| no successful lake copy in 24 h | `kubectl -n backup get jobs`; logs of the newest `lake-sync` job (a listing error of the copy fails the night on purpose, instead of a silent full bundle) |
| lake restore drill missing / failed | `kubectl -n ops get jobs`; logs of the newest `lake-restore-drill` job (containers `restore-objects`, `check`) |
| lakeFS GC failed / check missing | `kubectl -n data get jobs`; logs of the newest `lakefs-gc` job; `kubectl -n ops logs` of the last gc-freshness job |
| silver not updated for 3 h | Airflow `silver_hourly` runs (a G2 fail is expected for incomplete hours); writer logs; `kubectl -n ops logs` of the last freshness job |
| silver hours missing or late | the `silver missing:` / `late:` lines in the newest `ops/silver-freshness` job; re-run the hour (section "Ingestion and silver timing"), or accept it in `SILVER_ACCEPTED_GAPS` |
| disk above 80% / disk check missing | `ssh` the VM: `df -h /`, `sudo k3s crictl rmi --prune`; `kubectl -n ops get jobs` (node-health) |
| Prometheus alerts firing | which ones: lines `firing:` in the logs of the newest `ops/node-health` job; then that alert's runbook link in Prometheus /alerts |
| bucket above N GB / all Object Storage above 15 GB | `oci os object list` on the bucket; dumps expire after 7 days, lake bundles and catalogs after 9 days: growth here means the lake itself grew (retention/GC, ADR-015) |
| Object Storage requests above 200 in an hour | who made them: the lake copy should make ~6 a night, the drill a few a day; a manual prune or restore is expected to trip it (ADR-016) |
| cost guard: COST LIMIT / not running | section "Cost kill-switch tripped" below; "not running": `kubectl -n ops logs` of the newest `cost-guard` job |

## A new job pod cannot connect for its first seconds
kube-router adds a new pod to the network-policy allow-lists a few seconds after it starts. Jobs must retry their
first connection (pg-backup waits for `pg_isready`). Symptom: "Connection refused" that disappears on a retry.
The instance-metadata call (`169.254.169.254`, for the compartment and region) retries too: 6 tries, 10 s each
(2026-11-22: `job-freshness` failed once on "No route to host" right after a rollout).

## Restore the lake (lakeFS metadata + objects)
It is drilled every day at 04:15 UTC (`ops/lake-restore-drill`: rebuilds lakeFS from the newest dump and the object
copy inside one throw-away pod, compares the MD5 of every object on `main`; alarm after 2 days without a pass).
Run it now, without touching anything live: `KUBECONFIG=~/.kube/oracle.yaml ./scripts/lake-restore-test.sh`. The real restore:
1. Stop writers: `./scripts/restore-mode.sh on` (pauses Argo CD, so the scale-downs stay; `off` at the end).
2. Objects: the copy is in bundles (ADR-016), not object by object. Take the first catalog in
   `platform-lake-backup/catalog/` written AFTER the dump you restore (the drill uses the newest, always after the
   02:30 dump); its second column lists the bundles; `rclone cat` each bundle `| tar -xz` into a staging volume, then
   `rclone move` the staging volume into `lake:lake`. The exact commands are the `restore-objects` container of
   `envs/oracle/ops/lake-restore-drill.yaml` (it does this daily into a scratch SeaweedFS). Run it from a pod in the
   `backup` namespace labelled `app: lake-sync` (SeaweedFS only accepts the lake copy and lakeFS), with the admin key
   of `data-seaweedfs-auth` in a temporary Secret deleted afterwards (the backup key is read-only). Size the staging
   volume at about the size of the lake (the drill uses 20 Gi).
3. Metadata: `./scripts/restore-databases.sh <folder> lakefs` from the newest complete dump (see below).
4. `./scripts/restore-mode.sh off`. Check: list `main` in lakeFS and read a bronze and a silver file; reconcile the spool
   (project: tests/phase3/run.sh).

## Restore a database
- Backups: `platform-backups/<date>/<HHMMSS>/` in Object Storage (one prefix per run, nightly, kept 7 days); a run
  is complete only if it has `_COMPLETE` (written last). The lake objects are copied nightly to `platform-lake-backup`. Prove they restore at any time:
  `./scripts/pg-restore-test.sh` (restores into scratch databases and compares row counts).
- Real restore: `./scripts/restore-mode.sh on` (a plain `kubectl scale` is undone by Argo CD's selfHeal within
  minutes), `./scripts/restore-databases.sh <folder> <db>` (one database: dropped WITH FORCE, recreated from its
  dump, then the bootstrap scripts), `./scripts/restore-mode.sh off`.

## A password must change
1. New version of the secret in the OCI Vault (console, or `oci vault secret update-base64`).
2. If it is a Postgres role: `ensure_pg_role` (scripts/lib.sh) with the new value, on each cluster.
3. The External Secrets Operator refreshes the Secret within 1 h (or annotate the ExternalSecret to force it).
4. Restart the pods that read it at startup.

## Where are the passwords?
`./scripts/vault-get.sh <secret> <field> | pbcopy`, e.g. `platform-argocd-admin-oracle password`,
`openmetadata-admin-oracle password`. Never in git, never printed.

## Oracle changed its service addresses
The backup and ops jobs may only reach the Oracle Services Network ranges of eu-madrid-1. `validate.yml` runs
`./scripts/check-oci-cidrs.sh` every Monday; if it fails (or the backup alarms fire with "connection timed out"),
copy the `+` lines it prints into the `oci-osn-cidrs` block of both egress policies and promote.

## A new project
`./scripts/new-project.sh <project> <component> [component ...]` scaffolds it (nothing committed): its Argo CD project
(only its namespaces), one namespace per component with the security labels, closed egress (DNS and itself), and
`projects/<project>/k8s/<component>/` for the manifests, which the projects ApplicationSet picks up. It then lists the
deliberate steps: secrets (vault + ClusterSecretStore conditions), opening the network it needs, the lakeFS
repository, DAGs. Review `git diff`, commit, check the local cluster, promote.

## A new namespace
Pods are refused until the namespace has the label `platform/network-reviewed` (admission rule
network-reviewed-namespaces). First write its NetworkPolicies (at least `deny-cloud-metadata`, see
`platform/k8s/network-policies`), then add the namespace to `platform/k8s/00-namespaces.yaml` with the label and a
comment saying which policy applies.

## SeaweedFS (storage emergencies only)
Not in the browser and not in `ui.sh`, on purpose: the filer has no login and can delete lake objects behind lakeFS'
back (no gates, no commit, no history). To look at the lake objects use lakeFS. For the storage itself:
```
kubectl -n data exec -it seaweedfs-0 -- weed shell
> s3.bucket.list            # buckets and their size
> fs.du /buckets/lake       # size of the lake bucket
> volume.list               # volumes and free space
```
Read-only commands only. Anything that writes or deletes here (`fs.rm`, `volume.delete`...) bypasses lakeFS:
restore from the backups instead (section "Restore the lake").

## Large changes on Oracle: promote in small steps
2 OCPU cannot restart many heavy pods at once. On 2026-11-15 pinning every chart image by digest restarted OpenSearch,
OpenMetadata, Prometheus, Grafana and Argo CD together: load reached 14, k3s' own database (kine) became too slow and
k3s exited ("Transaction commit failed"); systemd restarted it and everything recovered in ~5 min, data intact.
For changes that restart several heavy workloads, promote one application at a time (or refresh them one by one) and
wait for the load (`uptime` on the VM) to fall below ~3 before the next.

## The lake copy cleans itself (no monthly prune)
The lake copy is in bundles (ADR-016): a full one when the newest full is 7 days old, small incremental ones nightly,
a catalog each time. The VM can never delete there (that makes the copy tamper-proof); Object Storage itself deletes
`bundles/` and `catalog/` older than 9 days (lifecycle rule in terraform/oracle/backups.tf), so a restore (newest full
+ the incrementals after it) always finds what it needs, and the copy stays at about 2.5x the lake.
`./scripts/lake-backup-prune.sh` remains for an exceptional manual prune **inspection only: it is dry-run only and
refuses `--apply`**. Why: its candidates come from object names, catalogs and `timeCreated` inside
`platform-lake-backup`, a prefix the VM can WRITE (ADR-013 lets the VM create/read but never delete) — a forged
catalog or name would make your OCI identity delete what the VM-writable prefix claims (confused deputy), and
`timeCreated` alone proves no provenance. Until candidates carry authenticated provenance from outside the
VM-writable prefix, deletion stays with the OCI lifecycle rules above. The dry run still lists what a prune would
candidate (`--max` caps a run); `--retired` additionally requires the drill proof bound to an explicit cluster and
Job (`--context --cluster-uid --job-uid --owner-uid`, see the script header).
The `objectstorage_requests_high` alarm warns when a day goes over 1,500 requests;
`storage_high` when the copy passes 12 GB, `storage_total_high` when all Object Storage passes 15 GB.

## HTTPS names (Tailscale Services on the VM)
`https://<airflow|grafana|argocd|lakefs|openmetadata>.taila669aa.ts.net`: one Tailscale Service per UI, served by the
VM (tagged `tag:platform`) with a Let's Encrypt certificate and handed to Traefik on 127.0.0.1:80; the Ingresses also
answer these names. Check or (re)configure: `./envs/oracle/tailscale-services.sh [--check]`. A rebuilt VM needs:
the tailnet policy as in `envs/oracle/tailscale-policy.hujson` (a copy of the console's; paste it back if lost), the
machine re-tagged `tag:platform`, the five Services defined (listed at the end of that file), then the script once. The sslip.io names and
`ui.sh` remain the fallback. No Kubernetes operator on purpose: its proxies run privileged (ADR-014).

## lakeFS garbage collection
Weekly CronJob `data/lakefs-gc` (Sundays 05:00 UTC, Oracle only), **mark and sweep** (`GC_SWEEP=true` since
2026-11-22, after the first reviewed sweep). Heartbeat: `ops/gc-freshness` posts `lake_gc_success` daily (alarms: 0,
or nothing for 2 days): it counts a scheduled run, or a whole cycle done by hand (a reviewed sweep with `GC_MARK_ID`,
or a manual `GC_SWEEP=true` run); a manual mark-only run never counts. If the scheduled run fails, a mark (step 1)
plus a reviewed sweep (step 2) keeps the alarm quiet for 8 days.
A manual run is always `kubectl -n data create job <name> --from=cronjob/lakefs-gc` (with `GC_SWEEP=true` set on it
for a whole cycle): only a Job made that way carries the `cronjob.kubernetes.io/instantiate=manual` annotation the
heartbeat looks for; a Job applied from a hand-written YAML does not count and the alarm would fire.
**Watch it grow:** the mark reads every commit (~240 a day). Note each Sunday its duration and peak memory
(`kubectl -n data logs`, `kubectl top`): 11.5 min and 874 MiB on 2026-11-22, deadline 3 h, limit 1536 Mi. Above
1 h, raise the driver memory in `envs/oracle/lakefs-gc/gc.yaml`; a lasting cap (e.g. one lakeFS repository per year) is still to be decided (project ADR-021, not written yet).
The steps below are how the first sweep was done (and how to sweep by hand after a failed run):
1. Read the report: `kubectl -n data logs job/<latest lakefs-gc job> | grep 'Report summary'`
   (`run_id` = the mark id, `num_deleted_objects` = how many it would delete).
2. First real deletion, of exactly that list: `KUBECONFIG=~/.kube/oracle.yaml ./scripts/lakefs-gc-sweep.sh <mark id>`.
   It refuses a mark older than 48 h, prints the marked objects (read-only key) and asks you to type `sweep`.
3. Once that went well, set `GC_SWEEP: "true"` in `envs/oracle/lakefs-gc/gc.yaml` (weekly mark and sweep).
GC retention (15 days, `scripts/lakefs-repo.sh`) must stay >= the dump lifecycle (7 days): CI checks it.

## Yearly lakeFS repository rotation (every 1 January; modbus ADR-021)
Why: lakeFS keeps every commit's metadata forever and the Sunday GC reads every commit, so one repository grows
without limit (~1.8 GB of metadata a year, the GC towards its 3 h deadline). Each year starts a NEW repository in its
OWN bucket (`industrial-lake-<year>` in `lake-<year>`) with the state of the old main; the old one stays 30 days
read-only, then is deleted. First real one was initially planned for **1-1-2027** (rescheduled by entry 46) (`industrial-lake` -> `industrial-lake-2027`, `lake` -> `lake-2027`).
Drilled on the local cluster on 2026-12-09 (times and output in modbus ADR-021, "Ensaio no local"). **That drill
predates the 2026-12 state machine: a fresh rotate→resume→delete-old drill is required before real use.** On
2027-01-01, Stéphane approved the revised sequence (modbus `docs/diario.md`, entry 46): the real rotation is
postponed until the hardened drill, hosted CI at the final SHA and independent GO. The rotation drill is distinct
from the ADR-035 promotion assay. The final clean-checkout pinned ref will be fixed only after the documentation
corrections, drill and CI; `cd2b1fc` is not the operative pin. For `delete-old`, the accepted evidence is the real
local rotate+resume plus refusal by the 30-day gate, complemented by offline apply coverage with fakes and an
injectable clock. Offline suites alone do not authorize promotion or rotation; no real apply before the retention
window is claimed. The first real `delete-old` starts with a dry run and requires separate authorization. See
`modbus_data_platform/docs/ensaio-rotacao-endurecida.md`.
Every rotation command requires an explicit `--env local|oracle` (or `LAKEFS_ROTATE_ENV`); the script never infers
"local" from missing Oracle resources. Oracle markers are verified as a cross-check.

**Pause/resume hardening (2026-12).** The pause is a fail-closed state machine. The first `rotate --apply` persists
a baseline (`$LAKEFS_ROTATE_STATE_DIR`, default `~/.lakefs-rotate-state`, keyed by cluster/context/rotation) BEFORE
mutating anything: the Argo CD auto-sync state, every write CronJob classified MAIN (initially active) / PRE
(already `suspend=true`) / ABSENT, and the writer/Airflow replicas. Baseline **v2 stores the full `automated`
object and restores it verbatim**; v1/bool-only baselines refuse. Retries load the baseline and never reclassify;
a missing or malformed baseline refuses. During the resume checks (writer, bronze, reconciliation, backup/drill)
Argo and ALL write CronJobs stay suspended. The `lake-repository` ConfigMap is applied only through a narrow
per-namespace apply using `git show HEAD:envs/<env>/lake/lake.env`; the working-tree file must be byte-identical
(`cmp`, including trailing newlines), the values must name NEW/bucket, and Oracle additionally requires
`promote-oracle == HEAD` (never a root sync).

Before Argo reactivation, every PRE CronJob must have direct `spec.suspend: true` in the applicable tracked
manifests (`envs/<env>` plus shared `projects`/`platform`, matched by kind/name/namespace). Missing/false fields,
a `suspend` only inside `jobTemplate.spec`, ambiguous duplicates (the refusal names both paths), unreadable
manifests, flow-style `metadata`/`spec` in a CronJob document, or a CronJob without a parseable
`metadata.name` refuse (with the manifest path). `data/lakefs-gc` is **Oracle-only**:
a local PRE reference to it indicates cluster/inventory drift and refuses; do not invent a local manifest to make
the proof pass. Convergence and final read-backs catch late Git/Argo resets. Any failure after reactivation calls
`finalize_rollback`: root/apps/appsets off, writer/Airflow at 0 and every PRESENT CronJob suspended, with read-back;
a present deployment must read exactly `0`, absent CronJobs are skipped, and any root/deployment/CronJob read-back
error or real rollback error is CRITICAL and requires manual verification. The baseline is retained for retry.
`--keep-argo-paused` and dry-run never mutate Argo. **With `--keep-argo-paused`, the Git PRE proof is skipped:
before any manual Argo reactivation the operator must perform that same proof or leave Argo paused.** Both Airflow
trigger paths (scheduler AND api-server) are scaled to 0; port-forwards use dynamic ports with endpoint identity
probes before any credentialed request. The bronze poll validates HTTP status and commit schema: only network/5xx
errors retry, while 4xx and malformed responses refuse. Every command, including status and dry-run, verifies the
environment/cluster markers and therefore needs cluster access.

**Retention (2026-12).** `read_only` records `read_only_at` only AFTER the restrictive branch protection is
verified by a post-PUT read-back (the PUT itself is conditional: `If-Match` with the ETag of the same GET; a 412
propagates without retry and without metadata). `delete_not_before = read_only_at + 30 days` — never
`rotation_started_at + 30 days`. The proof is also recorded in the NEW repository (`rotation_read_only_at` /
`rotation_delete_not_before`, linked to the `rotation_id`), so `--bucket-only` (old already absent) proves the
window from the new repository alone; an old rotation without this proof refuses `--bucket-only`. Timestamps must
be timezone-aware; naive or invalid ones refuse. `delete-old` revalidates identity, `default_branch==main`,
OLD presence/absence, metadata/proof/rotation, resume markers, bucket sharing and consumers after the
confirmation and immediately before EACH delete. **Design limit:** these re-reads narrow the check-then-act race
but do NOT replace an atomic lock/CAS on the backend — lakeFS has no conditional DELETE, so the window between
the last read and the DELETE remains; keep it minimal and do not run other mutations concurrently. Size/`df` output
parsing is format-sensitive and fails closed: if the human-readable format changes, update and test the parser before
running a rotation.

**Repository setup (`lakefs-repo.sh`).** The script never POSTs an empty communication-preferences email. If
`comm_prefs_missing=true`, it refuses before bucket mutation where possible and re-reads `setup_lakefs` after setup,
refusing again if prefs become required. On a fresh installation with the email subscription enabled, disable the
subscription first or use a separately reviewed setup with a real email and the SAME vault keys; do not create
replacement admin credentials in the UI, outside the vault flow.

**API retry policy (2026-12, F1/F2/F19).** Only idempotent **GET** requests retry on 502/503/504 or a network
error (port-forward hiccup). **POST/PUT/DELETE propagate immediately** — a retried POST could duplicate a
commit/merge/tag/branch/metadata write, and a retried conditional PUT (`If-Match`) has an AMBIGUOUS outcome when
the response is lost (the first PUT may have applied). After an ambiguous error the operator must **re-GET and
investigate, never retry blindly**. A final network error surfaces as `ApiError` (code 0), not a raw exception.

**Baseline ETag pinning (2026-12, F3).** The rotation baseline in OLD records `rotation_protection_etag` — the
ETag of the GET that read the rules saved in `rotation_previous_protection`. On retry, if the fresh GET ETag
differs from the baseline ETag, the rotation **refuses before the PUT** and does NOT overwrite the baseline:
the protection changed since the baseline was recorded (possibly a crashed retry whose PUT applied, or a manual
change). The operator must investigate the current protection of OLD and recover manually before retrying.
This is a deliberate fail-closed trade-off: an automatic retry could silently restore stale rules over a
concurrent change; a manual recovery is slower but never wrong.

**Reminder.** Early December: put "lakeFS rotation, runbook" in the calendar for 1 January and do the December steps.

**In December (once, before the day).**
1. The name lives in ONE place per environment: `envs/<env>/lake/lake.env` (ConfigMap `lake-repository` in ingest,
   airflow, data, ops, backup; app `lake-config`). CI (`scripts/check-lake-name.sh`) fails if it is written elsewhere.
   Check on Oracle that every component reads it:
   `kubectl -n ingest exec deploy/writer -- printenv LAKEFS_REPOSITORY` and, in an Airflow task log, the same variable;
   `kubectl get cm -A -l platform/lake-config=true` (5 ConfigMaps on Oracle).
2. The lake copy's read-only SeaweedFS key must read the new bucket too (restarts SeaweedFS: not on the day):
   `./scripts/seaweedfs-lake-reader.sh lake lake-2027`, then `KUBECONFIG=~/.kube/oracle.yaml ./scripts/seaweedfs-lake-reader.sh --apply`.
3. Dry run on Oracle, to see the real numbers (nothing changes):
   `KUBECONFIG=~/.kube/oracle.yaml ./scripts/lakefs-rotate.sh rotate industrial-lake industrial-lake-2027 lake-2027 --env oracle`
   It prints the size of main and of the bucket (`_lakefs/` = metadata), free disk, and the date of the newest FULL
   bundle of the old bucket's copy (a few Object Storage read requests).

**On the day (~30 min of work, ~5 min without writes to the lake; the collector keeps the spool).**
1. Dry run again (step 3 above). If it says **REFUSED: within 2 days of a full bundle** (the weekly full of `lake` fell
   on 30 or 31-12): either wait 1-2 days, or go on with `--accept-full-overlap` and, once the new copy has its full
   verified by the drill, inspect what pruning the old copy would candidate (`./scripts/lake-backup-prune.sh --copy
   lake --retired --new-copy lake-2027 --repository industrial-lake-2027 --drill-job <kept-ops-job> --context <ctx>
   --cluster-uid <uid> --job-uid <uid> --owner-uid <uid>`, dry run only — `--apply` is refused, see "The lake copy
   cleans itself"). Choose with the numbers the dry run shows (ADR-021 §5.2, point 4).
2. `KUBECONFIG=~/.kube/oracle.yaml ./scripts/lakefs-rotate.sh rotate industrial-lake industrial-lake-2027 lake-2027 --apply --env oracle`
   pause (Argo CD auto-sync off, writer and scheduler at 0) -> bucket + repository (`lakefs-repo.sh`) -> copy of main
   inside SeaweedFS (server-side, EUR 0) + `_archive/industrial-lake/` (commit log, tags) -> hooks (the project's
   `quality/install_hooks.py`, from `$MODBUS_DIR`) -> start-up release (the release LATEST_STABLE named, re-tagged
   with the same name) + LATEST_STABLE -> old repository read-only (branch protection `*`, with the exact new head
   recorded for a possible undo). If a step fails, fix and run the same command again: repository steps are
   idempotent. **Exception:** if it stopped after creating only the bucket, the script refuses for inspection; if the
   bucket is empty, remove it or run `scripts/lakefs-repo.sh <new> <new-bucket>` once before rerunning.
3. `envs/oracle/lake/lake.env`: `LAKEFS_REPOSITORY=industrial-lake-2027`, `LAKE_BUCKET=lake-2027`; commit, push,
   `./scripts/promote-oracle.sh`. (The local cluster has its own `envs/local/lake/lake.env`: rotate it separately, or not.)
4. `KUBECONFIG=~/.kube/oracle.yaml ./scripts/lakefs-rotate.sh resume industrial-lake industrial-lake-2027 --apply --env oracle`
   Argo CD back on (new ConfigMaps, replicas), writer restarted and checked, first bronze commit in the new repository,
   mandatory spool <-> bronze reconciliation, then a dump, the FIRST copy of `lake-2027` (FULL: its catalog folder
   `catalog/lake-2027/` is empty) and the restore drill. CronJobs are resumed only after every step succeeds; a
   reconciliation failure aborts the resume. The old repository is no longer copied, GC'd or checked.
5. Next morning: `silver-freshness` and `pipeline-freshness` quiet; gold_daily 02:40 made a release in the new
   repository; lake-sync 03:00 an incremental of `lake-2027`; lake-restore-drill 04:15 says
   `industrial-lake-2027: ... OK` (and lists `industrial-lake` as "not checked"). Sunday: the GC runs on the new one.

**Alarms during the 9 days after the rotation.** The old copy (bundles of `lake`) is no longer written but Object
Storage keeps it 9 days; the new full of `lake-2027` comes on top. `storage_high` (lake copy above 12 GB) and
`storage_total_high` (all above 15 GB) may fire: **expected**. Look at the numbers (`oci os bucket get --bucket-name
platform-lake-backup --fields approximateSize`): below 20 GB in all nothing costs. If the total keeps rising towards
19-20 GB, or the 2-day rule was overridden: the old copy still stops by itself on day 10 (lifecycle rule).
`./scripts/lake-backup-prune.sh --copy lake --retired ...` only LISTS the candidates (dry run; `--apply` is refused —
confused deputy, see "The lake copy cleans itself"), so freeing space sooner than day 10 is a deliberate manual OCI
console operation outside this script, done only after the drill passed on the new copy. Otherwise they stop by
themselves on day 10.

**Going back.** Before `resume`, and only while every consumer still names the old repository and new main equals the
recorded `rotation_new_head`: `./scripts/lakefs-rotate.sh undo-read-only industrial-lake --apply --env oracle`, then
`./scripts/restore-mode.sh off` (Argo CD re-applies git, still on the old name), then delete the new repository and
bucket. Once `resume` starts it is recorded in metadata and undo is refused, even if resume later fails: fix forward.

**After 30 days from the effective rotation (date rescheduled by entry 46).** The first command is a separately
authorized dry run: `./scripts/lakefs-rotate.sh delete-old industrial-lake --env oracle`. It refuses before
`delete_not_before`, if lake.env does not name the repository it was rotated to, without 25 releases and a
LATEST_STABLE in the new one, without a successful restore drill of the new one in the kept Jobs, or if the
reconciliation fails. Then, only with separate explicit authorization, `--apply` and type the old name: deletes the
lakeFS repository and the bucket `lake`.
Bucket absence is verified through the structured S3 API, not trusted from the delete command's exit code. Then
`./scripts/seaweedfs-lake-reader.sh` (only the current bucket) + `--apply`. The pg dumps shrink (fewer commits).
If the repository was deleted but bucket removal failed, repeat ONLY the bucket step after the same checks:
`./scripts/lakefs-rotate.sh delete-old industrial-lake industrial-lake-2027 lake --bucket-only --env oracle`
(dry run, then `--apply`). This requires the rotation evidence recorded in the new repository; older rotations without
it are refused rather than guessing. Next: 1-1-2028, `industrial-lake-2028` in `lake-2028`.

## CPU and memory headroom (2 OCPU, 12 GB)
The kubelet reserves 250m CPU and 768Mi for k3s and the OS (`kubelet.conf.d/98-reserved.conf`, bootstrap-vm.sh):
pods see 1.75 CPU. Requests follow measured use (`kubectl top pods -A`); heavy JVMs (OpenMetadata, OpenSearch) and
Prometheus have CPU limits. Re-runnable batch jobs (GC, drill) use PriorityClass `platform-batch`. Memory eviction by the kubelet (k3s
`config.yaml`: soft 600Mi for 1 min, hard 300Mi) evicts pods over their requests first, then by priority; the kernel
OOM killer (QoS-based, priority-blind) only acts if memory runs out faster than that.

## Zero cost: a budget alert arrived
Zero cost is a hard requirement. The tenancy budget (terraform/oracle/budget.tf) emails on ANY charge (EUR 0.01) and
on a forecast over EUR 0.05. When it fires:
1. Cost by service this month (read-only):
   `oci usage-api usage-summary request-summarized-usages --tenant-id <tenancy> --time-usage-started <1st of month>
   --time-usage-ended <tomorrow> --granularity DAILY --query-type COST --group-by '["service","skuName"]'`
2. Usual suspects and their free limits: Object Storage requests (50,000/month: the lake copy must stay in bundles,
   ADR-016) and storage (20 GB); block storage (200 GB incl. the boot volume, 5 volume backups); A1 compute (Always Free:
   2 OCPU / 12 GB in total, which this VM already uses entirely: never raise `ocpus`/`memory_in_gbs`); Vault (software keys only; never a virtual private vault); load balancers and reserved IPs (none).
3. Stop the source first (suspend the CronJob in git, promote), then fix the design, then re-enable.

## Cost kill-switch tripped (VM stopped on purpose)
The hourly guard (envs/oracle/ops/cost-guard.yaml, ADR-017) found the month's spend at EUR 1.00 or more: it created the
tenancy quota `cost-guard-zero` (nothing paid can be created) and soft-stopped the VM. Nothing was deleted.
1. Find the cause first: cost by service (command in the section above). Fix it in git before resuming, or the jobs
   that caused it run again when the VM starts (suspend the CronJob, promote after the VM is up).
2. Resume from the Mac: `./scripts/cost-guard-resume.sh --dry-run`, then without `--dry-run`. It deletes the quota,
   tags the VM `cost-guard-ack=<YYYY-MM>` (the guard only reports for the rest of that month) and starts the VM.
3. After ~3 minutes: `ssh ubuntu@platform-oracle 'sudo k3s kubectl get nodes'`, then the Argo CD apps healthy.
**Resume within 9 days.** Object Storage lifecycle rules keep running while the VM is off: lake bundles and catalogs
go after 9 days and dumps after 7, and with the VM stopped no new ones are written. Past 9 days the off-site lake copy
is gone (the lake on the VM disk is intact); the first night after resuming writes a full bundle again.
Testing the guard without acting: render the CronJob as a Job with THRESHOLD=0.001 and DRY_RUN=true (it prints
"DRY RUN: would create quota ... and SOFTSTOP"). Never test with DRY_RUN=false: it stops the VM.

## Safeguards: nothing fills up, nothing costs (all email the alert address)
| Risk | Guard |
|---|---|
| Any charge on the tenancy | budget alert at EUR 0.01 actual, EUR 0.05 forecast (budget.tf) |
| A runaway charge | ops/cost-guard hourly: at EUR 1.00 in the month, zero quotas + soft-stop the VM, never deletes (ADR-017); alarms when tripped and when the guard stops |
| Object Storage requests (50k free/month) | lake copy in bundles (ADR-016); alarm above 1,500 requests in a day |
| Object Storage space (20 GB free) | alarms at 12 GB (lake copy), 5 GB (dumps) and 15 GB (all buckets); dumps expire after 7 days, lake bundles and catalogs after 9 days |
| Spool (Postgres) growth | ingest/spool-retention daily: events of exported batches older than 7 days, rejected ones older than 30 |
| VM disk | ops/node-health every 30 min, alarm above 80% and when the check stops; kubelet image GC from 70% and after 14 days unused; kubelet evicts pods at 95% |
| VM memory | OCI MemoryUtilization alarm above 92%; kubelet eviction at 600Mi (soft) / 300Mi (hard), 60 s per pod |
| CPU starvation of k3s | 250m CPU and 768Mi reserved for k3s/OS; CPU limits on the heavy JVMs and Prometheus |
| Lake growth | bronze 15 days, weekly lakeFS GC (heartbeat + alarm), branch pruning |
| Prometheus / logs | retention 2 days / 1.5 GB; Airflow log groomer; journald ~80 MB |
| A job silently stopped | ops/job-freshness posts hours since each daily/weekly job last succeeded (alarms above 26 h, GC above 194 h); absence alarms ([3h]) for silver, disk, cost guard and the checker itself |
| The BI on old data (gold, G1, ML) | ops/pipeline-freshness every 30 min: hours since the end of the day LATEST_STABLE covers (alarm above 30 h, also when a rollback froze it), batches the G1 refused in 24 h (above 0), hours since the newest ML prediction (above 6 h); absence alarm [3h]. Setup once: `scripts/vault-new-password.sh ops-ops-monitor-oracle ops_monitor`, then the two `scripts/bootstrap-postgres-*.sh`, then `terraform apply -target` the four alarms |
| Monitoring reads (1,000 million datapoints/month free) | alarm windows of 1 h or 3 h only: never [1d] (four [1d].absent() alarms read ~110M a day, 2026-11-21) |
| A failed Job, crash loop, full volume... | Prometheus alert rules counted by ops/node-health (no Alertmanager): OCI alarm when any warning/critical fires |
