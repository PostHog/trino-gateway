# Container image publishing

The `publish-ecr` job of the `ci` workflow publishes a multi-architecture
image of `PostHog/trino-gateway` to the `trino-gateway` repository in the
internal Amazon ECR registry. It runs only for a push to `main` (or a manual
run of the workflow from `main`) and only after all four test jobs
(`maven-build`, `trino-container-tests`, `oracle-mysql-tests`,
`transaction-tests`) and both native image build jobs (`docker-build-amd64`,
`docker-build-arm64`) of the same run passed. It does not publish to Docker
Hub, GHCR, or any other registry.

On `main` pushes (and `workflow_dispatch` runs from `main` or with
`dry_run=true`), `maven-build` uploads the `gateway-ha` jar it compiled and
tested as a one-day workflow artifact so nothing is compiled a second time.
Two native builder jobs — `docker-build-amd64` (`ubuntu-latest`) and
`docker-build-arm64` (`ubuntu-24.04-arm`) — download that jar and run
`docker/build.sh -a <arch>` (with `TRINO_GATEWAY_JAR` pointing at that jar)
to build, smoke-test, and export a per-architecture OCI layout without QEMU
emulation or Java. Inspect `docker-build-amd64` and `docker-build-arm64` to
diagnose Dockerfile or container smoke-test failures. Once all four test jobs
and both native builds succeed, `publish-ecr` downloads both OCI layouts,
runs `docker/oci-index.sh` to assemble one annotated multi-arch OCI index,
and publishes it with `crane push --index`. Pull requests do not build the
container image; a broken Dockerfile surfaces on the merge to `main` (or via
a `workflow_dispatch` dry run).

## Registry access

The workflow authenticates with GitHub OIDC and assumes the IAM role named by
the repository secret `TRINO_GATEWAY_AWS_ECR_PUBLISH_IAM_ROLE`. That role is provisioned
outside this repository, trusts only `refs/heads/main` of this repository, and
may push only to the `trino-gateway` ECR repository. The registry hostname is
taken from the ECR login step, so no account identifier is committed here. The role ARN
is a secret rather than a variable because this repository is public and
variables are readable by anyone. The workflow fails early when the secret is
unset.

## Tags and immutability

Each release is one OCI index with both architectures, tagged
`r<YYYYMMDDHHmm>-<sha6>` where the suffix is the first six characters of the
built commit. The index carries `org.opencontainers.image.revision` (full
commit) and `org.opencontainers.image.source` annotations, and each
architecture image carries the same values as labels. Kargo's Warehouse
discovers releases lexically by that tag grammar and checks the annotations
against the tag before it creates Freight. The ECR repository enforces tag
immutability and carries no floating tags such as `main` or `latest`.

A rerun for a commit that already has a release tag does not publish again.
It verifies the newest existing release for that commit and reports its
digest, because a rebuild can produce different bytes when base images or
package dependencies change. Pin deployments to `@sha256:<digest>`; the
publication summary gives the resulting digest.

## Consumers

Deployments pull from the internal registry with account-scoped ECR pull
grants configured alongside the repository. An image upgrade is a reviewed
digest change in the deployment configuration, not an automatic rollout.
