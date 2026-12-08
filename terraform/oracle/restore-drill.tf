# The rebuild drill (modbus ADR-028, option C): the local cluster, rebuilt from scratch, restores Oracle's backups.
# For that, the Mac reads the two backup buckets — and nothing else — with the key it already has for the local
# External Secrets Operator (group eso-readers, private key in ~/.oci/eso-reader/, never in git or in a cluster other
# than the local one). No new user, no new key: a policy that exists ONLY while the drill runs.
#   on:  terraform apply -target=oci_identity_policy.restore_drill -var restore_drill_enabled=true
#   off: terraform apply -target=oci_identity_policy.restore_drill            (the default false deletes it)
# Read only (no write, no delete), and only platform-backups and platform-lake-backup: platform-tfstate, in the same
# compartment, stays out.
variable "restore_drill_enabled" {
  description = "Let the eso-readers group read the backup buckets, for the rebuild drill only (modbus ADR-028)"
  type        = bool
  default     = false
}

resource "oci_identity_policy" "restore_drill" {
  count          = var.restore_drill_enabled ? 1 : 0
  compartment_id = var.compartment_id
  name           = "platform-restore-drill"
  description    = "TEMPORARY (modbus ADR-028): eso-readers may read the backup buckets during the rebuild drill"
  statements = [
    "Allow group ${oci_identity_group.eso_readers.name} to read buckets in compartment ${oci_identity_compartment.backups.name} where any {target.bucket.name = '${oci_objectstorage_bucket.backups.name}', target.bucket.name = '${oci_objectstorage_bucket.lake.name}'}",
    "Allow group ${oci_identity_group.eso_readers.name} to read objects in compartment ${oci_identity_compartment.backups.name} where any {target.bucket.name = '${oci_objectstorage_bucket.backups.name}', target.bucket.name = '${oci_objectstorage_bucket.lake.name}'}",
  ]
}
