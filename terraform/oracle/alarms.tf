# Alarms that must work even when the whole VM is down, so they live in OCI Monitoring (outside the VM) and send email
# through OCI Notifications. All free: Always Free includes the Monitoring data points and 1000 email notifications
# a month. The in-cluster Prometheus/Grafana (platform/monitoring) covers everything inside the cluster.

resource "oci_ons_notification_topic" "alerts" {
  compartment_id = var.compartment_id
  name           = "platform-alerts"
  description    = "Alarms of the data platform"
}

# OCI emails a confirmation link to this address: the subscription only works after it is clicked.
resource "oci_ons_subscription" "email" {
  compartment_id = var.compartment_id
  topic_id       = oci_ons_notification_topic.alerts.id
  protocol       = "EMAIL"
  endpoint       = var.alert_email
}

locals {
  vm = "resourceId = \"${oci_core_instance.platform.id}\""
}

# "No heartbeat" alarms use <metric>[<window>].absent(): absent over the WHOLE window ([3h]).
# Not <metric>[1h].absent(26h): OCI evaluates that hour by hour, so it fired one hour after every heartbeat
# (2026-11-14/16: false alerts after each backup).
# Not [1d] either (2026-11-21): OCI re-reads the whole window every minute, and the four [1d] alarms used ~110 million
# datapoints a day, past the free 1,000 million a month. The daily jobs are watched instead through job_age_hours
# (ops/job-freshness, every 30 min: hours since each CronJob last succeeded) over a 1-hour window.
resource "oci_monitoring_alarm" "vm_down" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: VM not reporting (down?)"
  namespace                    = "oci_computeagent"
  query                        = "CpuUtilization[1m]{${local.vm}}.absent()"
  severity                     = "CRITICAL"
  pending_duration             = "PT10M"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The platform VM sent no metrics for 10 minutes: it is probably down. Try ssh ubuntu@platform-oracle, else the OCI console."
  repeat_notification_duration = "PT4H"
}

resource "oci_monitoring_alarm" "cpu_high" {
  compartment_id        = var.compartment_id
  metric_compartment_id = var.compartment_id
  display_name          = "platform: CPU above 90% for 30 min"
  namespace             = "oci_computeagent"
  query                 = "CpuUtilization[5m]{${local.vm}}.mean() > 90"
  severity              = "WARNING"
  pending_duration      = "PT30M"
  is_enabled            = true
  destinations          = [oci_ons_notification_topic.alerts.id]
  body                  = "The platform VM has used more than 90% CPU for 30 minutes (2 OCPU). Check Grafana: Kubernetes / Compute Resources."
}

resource "oci_monitoring_alarm" "memory_high" {
  compartment_id        = var.compartment_id
  metric_compartment_id = var.compartment_id
  display_name          = "platform: memory above 92% for 15 min"
  namespace             = "oci_computeagent"
  query                 = "MemoryUtilization[5m]{${local.vm}}.mean() > 92"
  severity              = "CRITICAL"
  pending_duration      = "PT15M"
  is_enabled            = true
  destinations          = [oci_ons_notification_topic.alerts.id]
  body                  = "The platform VM has used more than 92% of its 12 GB for 15 minutes: pods may be evicted or OOM-killed."
}

# The nightly backup posts backup_success after a successful upload (envs/oracle/backup). No data point in a day
# means the backup did not run or failed: a dead man's switch for the backups.
resource "oci_monitoring_alarm" "backup_missing" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: no successful backup in 24 h"
  namespace                    = "platform_backup"
  query                        = "job_age_hours[1h]{job = \"pg-backup\"}.max() > 26"
  severity                     = "CRITICAL"
  pending_duration             = "PT1H"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The nightly database backup has not succeeded in the last 24 hours. Check: kubectl -n backup get jobs; logs of the latest pg-backup job."
  repeat_notification_duration = "PT12H"
}

resource "oci_identity_policy" "metrics" {
  compartment_id = var.compartment_id
  name           = "platform-post-metrics"
  description    = "The VM may post its own custom metrics (heartbeats, disk use), nothing else"
  statements = [
    "Allow dynamic-group ${oci_identity_dynamic_group.platform_instances.name} to use metrics in tenancy where any {target.metrics.namespace = 'platform_backup', target.metrics.namespace = 'platform_pipeline', target.metrics.namespace = 'platform_node'}",
  ]
}

# The hourly silver must keep up: a job in the backup namespace checks the newest silver commit in lakeFS every 30 min
# and posts silver_fresh while it is less than 3 h old (envs/oracle/ops/silver-freshness.yaml). No data point for
# 3 h means the pipeline stalled (or the check itself stopped).
resource "oci_monitoring_alarm" "silver_stale" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: silver not updated for 3 h"
  namespace                    = "platform_pipeline"
  query                        = "silver_fresh[3h].absent()"
  severity                     = "WARNING"
  pending_duration             = "PT5M"
  is_enabled                   = var.modbus_running
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "No silver hour merged into lakeFS main for 3 hours. Check Airflow (silver_hourly runs) and the writer."
  repeat_notification_duration = "PT6H"
}

# The nightly lake copy posts lake_sync_success when it finishes (envs/oracle/backup/lake-sync.yaml).
resource "oci_monitoring_alarm" "lake_sync_missing" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: no successful lake copy in 24 h"
  namespace                    = "platform_backup"
  query                        = "job_age_hours[1h]{job = \"lake-sync\"}.max() > 26"
  severity                     = "CRITICAL"
  pending_duration             = "PT1H"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The nightly copy of the lake objects has not succeeded in the last 24 hours. Check: kubectl -n backup get jobs; logs of the latest lake-sync job."
  repeat_notification_duration = "PT12H"
}

# The drill also posts lake_drill_success = 0 when its check fails: that alarms at once, not after two days.
resource "oci_monitoring_alarm" "lake_drill_failed" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: lake restore drill FAILED"
  namespace                    = "platform_backup"
  query                        = "lake_drill_success[1h].min() < 1"
  severity                     = "CRITICAL"
  pending_duration             = "PT1M"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The lake restore drill ran and found objects missing or changed in the backup. Read: kubectl -n ops logs job/<latest lake-restore-drill job> -c check"
  repeat_notification_duration = "PT24H"
}

# The daily lake restore drill posts lake_drill_success every run that reaches its check (envs/oracle/ops/lake-restore-drill.yaml):
# nothing for 2 days means it did not even get that far.
resource "oci_monitoring_alarm" "lake_drill_missing" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: lake restore drill not run in 24 h"
  namespace                    = "platform_backup"
  query                        = "job_age_hours[1h]{job = \"lake-restore-drill\"}.max() > 26"
  severity                     = "WARNING"
  pending_duration             = "PT1H"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The daily lake restore drill (ops/lake-restore-drill, 04:15 UTC) has not posted a result in the last 24 hours. Run ./scripts/lake-restore-test.sh and read its output."
  repeat_notification_duration = "PT24H"
}

# lakeFS GC heartbeat (envs/oracle/ops/gc-freshness.yaml, daily): 0 = no successful GC in 8 days; nothing = the check
# itself did not run. Without GC the lake grows until storage_high fires, weeks later.
resource "oci_monitoring_alarm" "lake_gc_failed" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: lakeFS GC has not succeeded in 8 days"
  namespace                    = "platform_backup"
  query                        = "lake_gc_success[1h].min() < 1"
  severity                     = "WARNING"
  pending_duration             = "PT1M"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "No lakefs-gc Job succeeded in the last 8 days. Check: kubectl -n data get jobs; logs of the latest lakefs-gc job."
  repeat_notification_duration = "PT24H"
}

resource "oci_monitoring_alarm" "lake_gc_check_missing" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: lakeFS GC check not running"
  namespace                    = "platform_backup"
  query                        = "job_age_hours[1h]{job = \"gc-freshness\"}.max() > 26"
  severity                     = "WARNING"
  pending_duration             = "PT1H"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The daily GC check (ops/gc-freshness) has not succeeded in the last 26 hours. Check: kubectl -n ops get jobs."
  repeat_notification_duration = "PT24H"
}

# VM disk (envs/oracle/ops/node-health.yaml posts it every 30 min; OCI does not measure an instance's filesystem).
resource "oci_monitoring_alarm" "disk_high" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: VM disk above 80%"
  namespace                    = "platform_node"
  query                        = "node_disk_used_pct[30m].max() > 80"
  severity                     = "WARNING"
  pending_duration             = "PT5M"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The VM disk is over 80% (kubelet evicts pods at 95%). Check: df -h /; sudo du -sh /var/lib/rancher/k3s/*; old images: sudo k3s crictl rmi --prune."
  repeat_notification_duration = "PT24H"
}

# Memory against what pods may use (node-health posts the 30-min peak of the working set as % of allocatable, and swap
# in MiB). ADR-022 7.4 / modbus ADR-026: the BI profile stays on only while the peak stays under 90% and swap under 1 GiB.
resource "oci_monitoring_alarm" "memory_ws_high" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: memory working set above 90% of allocatable"
  namespace                    = "platform_node"
  query                        = "node_mem_ws_pct[30m].max() > 90"
  severity                     = "WARNING"
  pending_duration             = "PT5M"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The node used more than 90% of its allocatable memory (10.6 GiB) in the last 30 min; the kubelet evicts pods below 600 Mi free. Check: kubectl top pods -A --sort-by=memory; the time of the peak in OCI Metrics Explorer (platform_node/node_mem_ws_pct). Plan B (ADR-026): Superset on demand."
  repeat_notification_duration = "PT24H"
}

resource "oci_monitoring_alarm" "swap_high" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: swap above 1 GiB"
  namespace                    = "platform_node"
  query                        = "node_swap_used_mib[30m].max() > 1024"
  severity                     = "WARNING"
  pending_duration             = "PT5M"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The VM swapped more than 1 GiB in the last 30 min: memory is short and everything slows down. Check: kubectl top pods -A --sort-by=memory; free -m on the VM."
  repeat_notification_duration = "PT24H"
}

resource "oci_monitoring_alarm" "disk_check_missing" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: VM disk check not running"
  namespace                    = "platform_node"
  query                        = "node_disk_used_pct[3h].absent()"
  severity                     = "WARNING"
  pending_duration             = "PT5M"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The disk check (ops/node-health) posted nothing for 3 hours. Check: kubectl -n ops get jobs."
  repeat_notification_duration = "PT24H"
}

# All buckets together (Always Free: 20 GB in total). The per-bucket alarms can each stay under while the sum does not.
resource "oci_monitoring_alarm" "storage_total_high" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = oci_identity_compartment.backups.id
  display_name                 = "platform: Object Storage total above 15 GB"
  namespace                    = "oci_objectstorage"
  query                        = "StoredBytes[1h].grouping().sum() > 15000000000"
  severity                     = "CRITICAL"
  pending_duration             = "PT1H"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "All buckets together are above 15 GB (Always Free: 20 GB in total). Check the dumps (7 days kept), the lake bundles (prune) and the lake size."
  repeat_notification_duration = "PT24H"
}

# Always Free includes 50,000 Object Storage requests a month; beyond that each 10k costs money. The lake copy once
# needed ~17k a day (ADR-016). A 1-hour window, not [1d] (a day-long window costs Monitoring reads at every evaluation,
# PLAN item 31): the busiest hour of a normal week was 123 requests (2026-11-21, a manual bundle test; usually < 40),
# the 15-11 incident ran at ~1,800/h. A slow creep below 200/h costs cents and the budget warns at the first cent.
resource "oci_monitoring_alarm" "objectstorage_requests_high" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = oci_identity_compartment.backups.id
  display_name                 = "platform: Object Storage requests above the free pace"
  namespace                    = "oci_objectstorage"
  query                        = "AllRequests[1h].grouping().sum() > 200"
  severity                     = "WARNING"
  pending_duration             = "PT5M"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "More than 200 Object Storage requests in an hour (Always Free: 50,000 a month). Check what ran: kubectl -n backup get jobs; kubectl -n ops get jobs; the lake copy should be ~6 requests a night (ADR-016)."
  repeat_notification_duration = "PT24H"
}

# Always Free gives 20 GB of Object Storage in total; warn well before the dumps and the lake copy reach it.
resource "oci_monitoring_alarm" "storage_high" {
  for_each              = { lake = { bucket = oci_objectstorage_bucket.lake.name, gb = 12 }, dumps = { bucket = oci_objectstorage_bucket.backups.name, gb = 5 } }
  compartment_id        = var.compartment_id
  metric_compartment_id = oci_identity_compartment.backups.id
  display_name          = "platform: bucket ${each.value.bucket} above ${each.value.gb} GB"
  namespace             = "oci_objectstorage"
  query                 = "StoredBytes[1h]{resourceDisplayName = \"${each.value.bucket}\"}.max() > ${each.value.gb * 1000000000}"
  severity              = "WARNING"
  pending_duration      = "PT1H"
  is_enabled            = true
  destinations          = [oci_ons_notification_topic.alerts.id]
  body                  = "Object Storage bucket ${each.value.bucket} is above ${each.value.gb} GB. Always Free includes 20 GB in total."
}

# Prometheus alert rules (kube-prometheus) have no Alertmanager on the VM: ops/node-health counts the firing
# warning/critical ones every 30 min and posts prometheus_alerts_firing (Watchdog and the "no Alertmanager" alerts are
# left out). Above 0 for two checks in a row = something in the cluster needs a look.
resource "oci_monitoring_alarm" "prometheus_alerts" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: Prometheus alerts firing in the cluster"
  namespace                    = "platform_node"
  query                        = "prometheus_alerts_firing[1h].min() > 0"
  severity                     = "WARNING"
  pending_duration             = "PT30M"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "Prometheus has warning/critical alerts firing (a failed Job, a crash loop, a full volume...). Which ones: kubectl -n ops logs job/<latest node-health> (lines 'firing:'), or Prometheus /alerts via Grafana."
  repeat_notification_duration = "PT24H"
}

# Silver holes (2026-11-17 audit): ops/silver-freshness posts silver_gap_hours, the closed hours of the last 48 that have
# bronze but no silver, or bronze written after their silver. Either one is a hole in silver that nothing else reports.
resource "oci_monitoring_alarm" "silver_gaps" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: silver hours missing or late"
  namespace                    = "platform_pipeline"
  query                        = "silver_gap_hours[1h].min() > 0"
  severity                     = "WARNING"
  pending_duration             = "PT1H"
  is_enabled                   = var.modbus_running
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "Silver has holes: hours with bronze but no silver, or bronze written after their silver ran. Which hours: kubectl -n ops logs of the newest silver-freshness job (lines 'silver missing' / 'late'). Re-run those hours in Airflow (clear the silver_hourly run; delete a leftover silver-<dt>-<hh> branch first)."
  repeat_notification_duration = "PT24H"
}

# The weekly lakeFS GC itself (Sundays 05:00): more than 8 days + 2 h since it last succeeded.
resource "oci_monitoring_alarm" "lake_gc_overdue" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: lakeFS GC not run for 8 days"
  namespace                    = "platform_backup"
  query                        = "job_age_hours[1h]{job = \"lakefs-gc\"}.max() > 194"
  severity                     = "WARNING"
  pending_duration             = "PT1H"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The weekly lakeFS garbage collection (data/lakefs-gc) has not succeeded for more than 8 days. Check: kubectl -n data get jobs; logs of the latest lakefs-gc job (runbook: lakeFS garbage collection)."
  repeat_notification_duration = "PT24H"
}

# The checker itself: job_age_hours stopped arriving (the four age alarms above would stay silent without it).
resource "oci_monitoring_alarm" "job_checker_missing" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: job freshness check not running"
  namespace                    = "platform_backup"
  query                        = "job_age_hours[3h].absent()"
  severity                     = "WARNING"
  pending_duration             = "PT1H"
  is_enabled                   = true
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "ops/job-freshness posted nothing for 3 hours, so the backup, lake copy, drill and GC age alarms cannot fire. Check: kubectl -n ops get jobs; logs of the newest job-freshness job."
  repeat_notification_duration = "PT24H"
}

# The data the BI shows (2026-12-09, review finding I3): ops/pipeline-freshness posts these every 30 min. Windows of 1 h
# or 3 h only (see above: [1d] reads too many datapoints); four alarms of one metric each read a few thousand a day.
resource "oci_monitoring_alarm" "latest_stable_stale" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: gold release (LATEST_STABLE) older than 30 h"
  namespace                    = "platform_pipeline"
  query                        = "latest_stable_age_hours[1h].min() > 30"
  severity                     = "WARNING"
  pending_duration             = "PT1H"
  is_enabled                   = var.modbus_running
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The BI shows a gold release that ended more than 30 h ago: the nightly gold_daily failed, the G3 gave warn/fail (the pointer does not move), or a rollback froze the pointer. Check Airflow (gold_daily) and the logs of the newest ops/pipeline-freshness job (it says FROZEN when frozen). Runbook: gold releases."
  repeat_notification_duration = "PT24H"
}

resource "oci_monitoring_alarm" "g1_rejected_batches" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: batches refused by the G1 in the last 24 h"
  namespace                    = "platform_pipeline"
  query                        = "g1_rejected_batches_24h[1h].max() > 0"
  severity                     = "WARNING"
  pending_duration             = "PT5M"
  is_enabled                   = var.modbus_running
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The G1 refused a batch: its rows are not in bronze (the report is in lakeFS under bronze/_rejected/<batch>/). Which batch: SELECT * FROM live.g1_batches WHERE status = 'fail' ORDER BY validated_at DESC (database ingest)."
  repeat_notification_duration = "PT24H"
}

resource "oci_monitoring_alarm" "ml_predictions_stale" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: ML predictions not updated for 6 h"
  namespace                    = "platform_pipeline"
  query                        = "ml_predictions_age_hours[1h].min() > 6"
  severity                     = "WARNING"
  pending_duration             = "PT1H"
  is_enabled                   = var.modbus_running
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "ml.predictions has no hour newer than 6 h: the ml_hourly DAG is failing or paused. Check Airflow (ml_hourly)."
  repeat_notification_duration = "PT24H"
}

resource "oci_monitoring_alarm" "pipeline_check_missing" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: pipeline freshness check not running"
  namespace                    = "platform_pipeline"
  query                        = "latest_stable_age_hours[3h].absent()"
  severity                     = "WARNING"
  pending_duration             = "PT1H"
  is_enabled                   = var.modbus_running
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "ops/pipeline-freshness posted nothing for 3 hours, so the gold, G1 and ML alarms cannot fire. Check: kubectl -n ops get jobs; logs of the newest pipeline-freshness job."
  repeat_notification_duration = "PT24H"
}

# The daily audit of the lakeFS main (modbus ADR-030, option A: detection instead of identities). Every component
# shares the admin key, so the hooks cannot tell WHO wrote; each pipeline write carries its own metadata mark, and the
# audit flags writes without it. pipeline-freshness posts the newest audit's count (quality.lake_audit).
resource "oci_monitoring_alarm" "lake_audit_findings" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: write to lakeFS main without its owner's mark"
  namespace                    = "platform_pipeline"
  query                        = "lake_audit_findings[1h].max() > 0"
  severity                     = "CRITICAL"
  pending_duration             = "PT5M"
  is_enabled                   = var.modbus_running
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "The daily lakeFS audit found commits on main that changed hooks, releases, ML models, gold or silver without the metadata mark of the pipeline that owns that path. Evidence (commit, path, message): Airflow, lake_housekeeping, task audit_main (lines 'ESCRITA SEM DONO'), or the detail column of the newest row in quality.lake_audit. Runbook: modbus ADR-030."
  repeat_notification_duration = "PT24H"
}

# The audit itself must keep running: more than 28 h since the last row (it runs daily at 03:30 UTC).
resource "oci_monitoring_alarm" "lake_audit_missing" {
  compartment_id               = var.compartment_id
  metric_compartment_id        = var.compartment_id
  display_name                 = "platform: lakeFS audit not run for 28 h"
  namespace                    = "platform_pipeline"
  query                        = "lake_audit_age_hours[1h].min() > 28"
  severity                     = "WARNING"
  pending_duration             = "PT1H"
  is_enabled                   = var.modbus_running
  destinations                 = [oci_ons_notification_topic.alerts.id]
  body                         = "No lakeFS audit recorded for more than 28 h: lake_housekeeping did not run, or audit_main could not write quality.lake_audit. Check Airflow (lake_housekeeping) and the logs of the newest ops/pipeline-freshness job."
  repeat_notification_duration = "PT24H"
}
