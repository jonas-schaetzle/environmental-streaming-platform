# AWS Plan Review And Cost Proposal

## December 8 Approved Execution

The dated proposals below are historical. The maintainer subsequently reported
prior project charges as negligible and explicitly approved the refreshed
December 8 plan and quote. It retained the single `t3.large`, Standard credits,
40 GiB gp3 baseline and operator-only SSH, with **24 aggregate instance/address
hours, four aggregate 40 GiB volume-days and 1 GB internet egress**. All retries
and both deployments share those allowances; they are not per deployment.

Fresh public rates were USD 0.096/instance-hour, 0.0952/gp3 GB-month,
0.005/IPv4-hour and 0.09/egress GB. Using a conservative 28-day storage month,
the approved maximum quantity estimate was **USD 3.058**, or **EUR 4.97 gross**
at assumed 1.25 EUR/USD and a 1.30 tax factor. These are buffers, not verified
account conversion/tax rates. No credit/free tier was assumed. The working
allocation was EUR 10 gross within the EUR 20 total gross project limit.

The approval included real ingestion, reboot, fresh provisioning/recovery,
demo, verified exports and deletion of only the newly created project resources
including root storage by December 11. Both deployments have now been removed;
see [execution, inventory and cost evidence](aws-integration-verification.md).
No further paid resource creation is authorized by this document.

## Live Plan Reviewed On 2026-12-01

The November plan-review package was resumed after the interrupted November 26
session. The maintainer confirmed the existing `default` AWS profile as the
project account and explicitly authorized one local project SSH key. The key is
kept under ignored `data/aws/ssh/`; its private file has mode 0600. Only its public
part is a Terraform input. No key was imported into AWS.

The existing non-root authentication succeeded. The reviewed public Canonical
Ubuntu 24.04 AMD64 image is named
`ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-20261129`, created on
November 29. The owner is Canonical and the image has no Marketplace product
codes. Account ID, current operator IPv4, exact AMI ID and public key are retained
privately in `data/aws/plans/2026-12-01_dculb2ca/inputs.tfvars.json`.

The normal live `terraform plan -detailed-exitcode` returned 2, the expected status
for a successful plan containing changes. The saved plan contains **11 creates,
zero updates and zero deletes**:

| Resource | Count | Reviewed configuration |
|---|---:|---|
| EC2 instance | 1 | Linux `t3.large`, Standard CPU credits, basic monitoring |
| Root volume, included in instance resource | 1 | Encrypted 40 GiB gp3; deletion on termination |
| VPC, subnet, internet gateway | 3 | Dedicated project network |
| Route table and association | 2 | Internet route for the project subnet |
| Security group | 1 | Separate SSH ingress and web egress rules |
| SSH ingress rule | 1 | TCP 22 from the current operator IPv4 `/32` |
| Web egress rules | 2 | TCP 80 and 443 |
| SSH public-key resource | 1 | Planned only; local private key excluded |

The root volume is an inline block, not a twelfth Terraform resource. IMDSv2 is
required, host poweroff maps to stop, and the bootstrap arms the eight-hour stop
timer. No public Kafka/view ingress, NAT gateway, load balancer, paid AMI,
persistent EIP, remote state backend or paid monitoring resource appears.

The private directory retains `demo.tfplan`, `plan.json`, `review-summary.json`,
the candidate metadata and plan logs. Plan/input files are ignored; do not publish
them or their account/IP/key values. No Terraform apply was run. The plan does
not establish create permissions, EC2 capacity, successful cloud-init or a working
runtime. A current tag-filtered EC2 read returned no project instances; it does
not prove zero historical account charges.

## Read-Only Recheck On 2026-12-03

The confirmed `default` profile authenticated as a non-root identity in the same
account as the reviewed plan. Free EC2 inventory calls in Frankfurt returned
zero active project instances and zero volumes, public addresses or VPCs tagged
`Project=environmental-streaming-demo`. These are scoped inventory counts, not
an account-wide billing audit. Sanitized results are retained in ignored
`data/verification/december_source_mcdfbi2m/aws-readiness.json`.

No apply, paid resource creation or deletion was executed. The maintainer has
described previous project charges as negligible, but a concrete upper bound,
billing currency and tax rate are still needed to finalize the gross calculation
and request the exact deployment approval. The December 1 price proposal below
remains dated and unapproved. Local data-density and retry verification can
proceed without cloud provisioning.

## Dated Price Proposal

Public rates were retrieved on December 1 through the free AWS Price List API.
Raw EC2, gp3 and data-transfer products are retained under ignored
`data/aws/pricing/2026-12-01_0_wm98dp/`. Public IPv4 uses the published
[AWS VPC rate](https://aws.amazon.com/vpc/pricing/). The
[AWS Price List documentation](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/price-changes.html)
describes the public price source. No Cost Explorer API was used.

The quantities are aggregate allowances through completion, across every retry
and deployment. They are not per-session or monthly allowances.

| Item | USD rate | Total proposed allowance | USD |
|---|---:|---:|---:|
| Frankfurt Linux shared On-Demand `t3.large` | 0.096/hour | 24 running hours | 2.3040 |
| gp3 capacity at baseline performance | 0.0952/GB-month | 40 GiB for seven aggregate days | 0.9520 |
| One public IPv4 | 0.005/address-hour | 24 address-hours | 0.1200 |
| Internet egress | 0.09/GB | 1 GB | 0.0900 |
| Total before conversion/tax | | | **3.4660** |

Storage uses a conservative 28-day month for proration. The transfer rate is the
first paid outbound tier; no free transfer allowance or credit is counted.
No additional gp3 IOPS or throughput is requested. Standard CPU credits avoid
Unlimited surplus-credit billing but can throttle the workload.

For a working buffer, 3.466 USD × **1.10 EUR/USD** × **1.30 tax factor** gives
**EUR 4.96**. These two factors are assumptions, not verified account exchange or
tax rates. A proposed **EUR 10 gross working allocation** leaves room for
execution variance within the **EUR 20 total gross project limit**, subject to
deducting all prior project charges. It is not a spending guarantee.

## Unresolved Approval Inputs

The maintainer reported prior project charges, billing currency and tax as
unknown. Credits are counted as zero. The available browser reached AWS sign-in,
so invoices and billing details were not inspected. Unknown charges are not zero
charges. The proposal is therefore **not yet a provisioning approval request**.

Confirm November project-attributable charges, continuing project costs,
December usage, account currency and tax privately in Billing. Update the
calculation and remaining total allowance, then request explicit approval for
the exact plan, aggregate runtime/storage/egress limits and evidence-retention
and teardown decisions. Recheck the operator IP and plan before execution.

## Teardown Walkthrough

This walkthrough reviews the lifecycle; it does not execute deletion:

1. Keep the application revision, private Terraform state, plan, exact inputs and
   an aggregate running-hours/storage/expense ledger locally under `data/`.
   Reboots reset the host timer; stopped EBS still consumes the storage allowance.
2. Before authorized teardown, stop writers, stop Kafka cleanly and export the
   complete required recovery set: Kafka state, producer state, checkpoints,
   Iceberg warehouse and reports. Verify hashes and measure the export against
   the total 1 GB egress allowance. Do not copy dependency/image caches as evidence.
3. Generate and review a destroy plan from the actual managed state. Confirm
   every resource belongs to this project and obtain explicit authorization for
   termination and loss of its root volume. No existing personal resource is
   included merely because it shares the account.
4. Execute only the authorized teardown. Termination deletes the root volume;
   stopping alone retains chargeable storage. Inspect the managed state and free
   control-plane inventory for remaining project instances, volumes, addresses
   and network resources. Retain the local evidence and Terraform records.
5. Review delayed billing and the final invoice. Reconcile all sessions against
   EUR 20 gross through December 11. Budget alarms and the timer are secondary
   guards, not hard cost caps.

See the [AWS runbook](aws-single-host.md),
[preflight boundaries](aws-preflight.md) and
[local demo rehearsal](demo-rehearsal.md).
