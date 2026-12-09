# AWS Export And Fresh-Machine Recovery

The [December 8 acceptance](aws-integration-verification.md) exercised this sequence
with application revision `39e587e`. Recovery is operator-driven and preserves
Kafka, producer state, all five checkpoints and Iceberg. It does not retrieve
unexported data from a deleted volume. It is not crash-consistent replication.
Any new paid session needs a refreshed quote and explicit cost/teardown approval.

## Retain The Exact Deployment Records

Keep reviewed inputs, saved plans, state and evidence under one private ignored
`data/aws/` directory. Use **the same absolute state path** with every Terraform
plan, apply, output and destroy operation; otherwise Terraform can select an
unrelated/default state. Do not mix the example state with another deployment.

```bash
run_dir="$PWD/data/aws/approved-session"
terraform -chdir=infra/aws plan -input=false \
  -state="$run_dir/terraform.tfstate" \
  -var-file="$run_dir/inputs.tfvars.json" \
  -out="$run_dir/demo.tfplan"
terraform -chdir=infra/aws show "$run_dir/demo.tfplan"
```

Review changes before applying any saved plan. Verify the AWS identity, current
operator `/32`, reviewed public AMI, Standard credits, encrypted 40 GiB gp3 at
3000 IOPS/125 MiB/s, and remaining aggregate limits. Save the created resource IDs
privately so each later destroy plan can be checked against exactly those IDs.
The root volume is part of the instance resource and is deleted on termination.

Use the reviewed SSH private key only locally. Authenticate each new host's key
against the EC2 console fingerprint before strict SSH connections. After stop/start
changes the IP, only accept the previously authenticated host key for that same
instance. Do not disable host verification. Keep AWS and OpenAQ credentials out
of Terraform and public artifacts. Pass the API key privately to the producer's
environment or an ignored `.env`; do not include it in a data export.

## Export Before Destroying Storage

1. Finish bounded ingestion and Spark jobs, stop the view and other writers,
   then stop Kafka cleanly. The checked run used a 60-second broker stop grace.
2. Record the application revision, installed versions, Kafka cluster/partition
   ranges and retained-record hashes, table counts/logical row hashes/snapshot
   IDs, all five query IDs/end offsets, and producer-state hashes. Preserve the
   new distinct-observation hourly checkpoint; do not substitute the legacy one.
3. Create a SHA-256 manifest of every regular file under `/opt/project/data/`.
   Create a GNU sparse gzip archive of that directory. Sparse handling matters
   for Kafka's preallocated segment/index files. Do not include `.env`, private
   keys, temporary secret files, virtual environments or dependency caches.
4. Check archive size against the remaining **aggregate** egress allowance before
   downloading over verified SSH. Compare the downloaded archive digest, its
   complete regular-file set, and every file digest against the remote manifest.
   Reject unsafe archive paths. Keep the manifest, archive, logs and deployment
   state locally. A successful transfer alone is not a verified recovery set.
5. Only after verification, review the actual destroy plan: the December check
   required 11 deletions, each matching a saved newly created resource ID, and
   no unrelated changes. Apply only the reviewed, authorized saved destroy plan
   with the same explicit state path. Confirm the managed state is empty.

## Restore To New Infrastructure

1. Recheck account, operator IP, costs and aggregate allowances. Produce/review
   a fresh 11-create plan from the now-empty managed state. Recreate one host;
   verify a different instance ID, new authenticated SSH key and completed
   cloud-init. Check actual disk parameters and active eight-hour stop timer.
2. Install the same application revision and pinned Python dependencies at the
   exact **`/opt/project`** path. Iceberg and Spark metadata contain absolute
   paths; moving the checkout is a migration, not this restore procedure.
3. Before starting Kafka, verify the target data directory is unused, verify the
   archive, and restore the complete `data/` tree. Do not restore over an active
   broker or existing checkpoint/warehouse. Preserve ownership and permissions.
4. Start the retained Compose broker. Create only missing topics; existing
   canonical topics must remain unchanged. Do not call `create_topics` with an
   empty list, reset offsets, replace producer state or create new checkpoints.
5. Without publishing input, run all five availableNow sinks. Require zero input
   in every query; identical query IDs, table counts/logical hashes and producer
   state; and the original Kafka cluster, partition ranges and record hashes.
   New process/run IDs are expected. Physical snapshot identity can differ after
   an identical weather replay; unchanged business content is checked separately.
6. Export and verify the replacement's data again, then perform its authorized,
   resource-ID-checked teardown. Query both owned root volume IDs explicitly for
   absence, plus tagged instances, volumes, public addresses and network/key
   resources. Retain all local recovery evidence after cloud deletion.

## Host Lifecycle And Limits

The broker and bounded application jobs are started explicitly after boot; the
check does not claim unattended source polling or automatic application startup.
A separate reboot test left one real weather record pending and checked that both
weather sinks read it after reboot while logical results stayed unchanged.

The timer test used a temporary `/run` override to power off after 20 seconds,
then confirmed stop/start removed the override and restored `OnBootSec=8h`.
It checks timer/service wiring, not eight hours of elapsed operation or a hard
budget cap. Track all sessions externally: reboot resets the timer, stopped EBS
still costs money, retries share allowances, and usage/billing may appear later.
