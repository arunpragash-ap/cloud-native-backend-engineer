# Mumbai demo deployment decision

The project budget is **USD 20 total**. An isolated two-hour verification window with immediate teardown is authorized. The default AWS CLI profile authenticated successfully. Use `--region ap-south-1` for deployment.

| Proposed resource | Mumbai on-demand USD/hour |
|---|---:|
| EC2 t4g.small Linux | 0.01120 |
| RDS PostgreSQL db.t4g.micro, Single-AZ | 0.02100 |
| Amazon MQ for RabbitMQ mq.m7g.medium, single broker | 0.09780 |
| ElastiCache for Redis OSS cache.t4g.micro, one node | 0.02000 |
| Instance subtotal | **0.15000** |

The subtotal is $25.20 for 168 hours, $109.50 for an idle 730-hour month or $134.70 for both. Two billable hours cost $0.30 before the additional items below. AWS lists the retired mq.t3.micro in its price catalog but excludes it from new brokers. [Supported RabbitMQ instance types](https://docs.aws.amazon.com/amazon-mq/latest/developer-guide/rmq-broker-instance-types.html) EBS, database and broker storage, backups, public IPv4, traffic, logs, credits and taxes are outside those figures. Provisioning, testing and deletion time count toward the window. Residual storage or networking resources can continue to incur charges. Verify versions and availability before launch. Prices were checked using the AWS Price List API and Mumbai regional offer files. [Mumbai MQ offer file](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonMQ/current/ap-south-1/index.json) · [Mumbai RDS offer file](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonRDS/current/ap-south-1/index.json) · [Mumbai ElastiCache offer file](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonElastiCache/current/ap-south-1/index.json)

Use one EC2 host for the Compose application processes, with private RDS, MQ and ElastiCache. This reuses the tested deployment model and shares spare compute across processes. EC2 requires patching, and loss of this host interrupts all application processes. Fargate allows independent task placement and replacement. An ECS service with a positive desired count keeps tasks running and serves requests without a per-request cold start; startup time matters during deployment, scaling and replacement. Both options require funding the managed dependencies. [ECS services](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/ecs_services.html)

## IAM setup

An IAM administrator can use **IAM → Policies → Create policy → JSON**, paste the selected document, then attach that customer-managed policy to the existing CLI user. The policies below are additive. Review the user's existing policies and permissions boundary separately.

- Attach `preflight-policy.json` for planning. Pricing:GetProducts retrieves public SKUs through the US East pricing endpoint. Mumbai Describe/List calls discover available classes, the VPC, subnets, security groups and existing service instances.
- For a restricted operator, replace ACCOUNT_ID in `demo-operator-policy.json` before attaching. CreateStack is limited to the named Mumbai project stack and an administrator-prepared CloudFormation deployment role. Describe and DeleteStack support verification and teardown. PassRole is limited to the two CloudFormation roles. SSM SendCommand is restricted to the tagged project instance and the AWS shell document. GetCommandInvocation retrieves the test result.
- The restricted-user setup assumes an administrator prepares the FulfillmentDemoDeploy service role with the permissions to manage the resources declared in `demo.yaml` and the service-linked roles required by the managed services. Pass that role ARN on stack creation. The current CLI user already had provisioning and teardown permissions, so this run used its existing permissions. Attaching an additional policy does not remove other access.
- `teardown-policy.json` belongs on the temporary FulfillmentTimedDemoCFN role trusted by CloudFormation. It permits status reads and removal of the demo’s tagged compute, named data services and stack identities. The one-shot schedule can request deletion of only its own stack with that role. Normal completion deletes the stack immediately, verifies deletion and removes the external teardown role.
- The host’s role and permissions are created by the template: Systems Manager connects without inbound SSH, and Secrets Manager reads are scoped to the three demo credentials. The data security group accepts database, broker and cache ports only from its own members. [AWS Budgets practices](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-best-practices.html)

## Reproduce the timed verification

Use the exact `fulfillment-demo-t05` stack name with the supplied IAM templates. The prerequisites are a default VPC or equivalent, at least two subnets in distinct AZs, internet egress for the host, and private routing between the host and the data services. The host has no inbound management port.

1. Prepare the external teardown role with the CloudFormation service trust principal and the account-substituted teardown policy. Check available instance/engine versions for Mumbai.
2. Create the stack from `demo.yaml` with `CAPABILITY_NAMED_IAM`, tag `Project=fulfillment-demo`, a 45-minute creation timeout and `--on-failure DELETE`. Supply Vpc, Subnets, TeardownRoleArn and DeleteAt (UTC, before the authorized deadline). For the restricted operator also pass the administrator-prepared deployment role with `--role-arn`.
3. Once the SSM instance is online, run `python3 infra/aws/run-checks.py prepare` from the repository root. It sends a source allowlist to the host and builds the image. After stack creation completes, run `python3 infra/aws/run-checks.py verify` once against the fresh database. The host retrieves its credentials locally, uses TLS for managed dependencies, migrates, seeds and runs the live test suite and broker smoke check.
4. Delete the stack immediately after the checks, wait for DELETE_COMPLETE, verify all physical resources are deleted and remove the external teardown role if created for this run. The one-shot scheduler is a fallback. Final AWS billing data can arrive later.

## Task 05 verification on 2026-12-06

Application commit `3d40c94` passed all 20 tests on one Mumbai t4g.small host connected to private RDS PostgreSQL, Amazon MQ for RabbitMQ 4.3 and ElastiCache for Redis OSS. The broker smoke test passed. All eight committed order events in that run had both a confirmed publication timestamp and an audit receipt. Separate local Compose workflow checks exercised the populated schema upgrade, publisher crash and lease recovery, fixed delay routing, unroutable messages and health failure recovery.

CloudFormation created the successful stack starting at 15:18 UTC. Verification finished at 15:27 UTC, and teardown completed at 15:31 UTC. The initial setup attempt rolled back after an invalid teardown-role ARN. Post-deletion checks found zero project brokers, databases, cache replication groups, retained host volumes or data snapshots. The hourly figures above are estimates; the final charge depends on AWS billing records.
