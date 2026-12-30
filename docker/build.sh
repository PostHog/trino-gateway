#!/usr/bin/env bash

set -euo pipefail

usage() {
    cat <<EOF 1>&2
Usage: $0 [-h] [-a <ARCHITECTURES>] [-r <VERSION>]
Builds the Trino Gateway Docker image

-h       Display help
-a       Build the specified comma-separated architectures, defaults to amd64,arm64
-r       Build the specified Trino Gateway release version, downloads all required artifacts
-j       Build the Trino Gateway release with specified Corretto JDK release, for example: 25.0.5.1.2

Environment:
TRINO_GATEWAY_JAR   Path to a prebuilt gateway-ha-<version>-jar-with-dependencies.jar
                    to package instead of gateway-ha/target; the version is read
                    from the filename, so neither Java nor Maven is needed
EOF
}

# Retrieve the script directory.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
# Optional prebuilt gateway-ha jar-with-dependencies (for example a CI
# artifact); a relative path is taken from the caller's directory.
TRINO_GATEWAY_JAR="${TRINO_GATEWAY_JAR:-}"
if [[ -n "${TRINO_GATEWAY_JAR}" && "${TRINO_GATEWAY_JAR}" != /* ]]; then
    TRINO_GATEWAY_JAR="${PWD}/${TRINO_GATEWAY_JAR}"
fi
cd "${SCRIPT_DIR}" || exit 2

SOURCE_DIR="${SCRIPT_DIR}/.."

ARCHITECTURES=(amd64 arm64)
TRINO_GATEWAY_VERSION=
# necessary to allow version parsing from the pom file
MVNW_VERBOSE=false

# The Corretto release is read directly from the pom so that packaging a
# prebuilt jar does not require Java or Maven. Allow overriding it explicitly.
CORRETTO_RELEASE="${TRINO_GATEWAY_CORRETTO_RELEASE:-}"
if [[ -z "${CORRETTO_RELEASE}" ]]; then
    CORRETTO_RELEASE=$(sed -n 's:.*<corretto\.release>\([^<]*\)</corretto\.release>.*:\1:p' "${SOURCE_DIR}/pom.xml" | head -n 1)
fi
if [[ -z "${CORRETTO_RELEASE}" ]]; then
    CORRETTO_RELEASE=$("${SOURCE_DIR}/mvnw" -f "${SOURCE_DIR}/pom.xml" --quiet help:evaluate -Dexpression=corretto.release -DforceStdout --raw-streams)
fi

while getopts ":a:h:r:j:" o; do
    case "${o}" in
        a)
            IFS=, read -ra ARCHITECTURES <<< "$OPTARG"
            ;;
        r)
            TRINO_GATEWAY_VERSION=${OPTARG}
            ;;
        h)
            usage
            exit 0
            ;;
        j)
            CORRETTO_RELEASE="${OPTARG}"
            ;;
        *)
            usage
            exit 1
            ;;
    esac
done
shift $((OPTIND - 1))

function check_environment() {
    if ! command -v jq &> /dev/null; then
        echo >&2 "Please install jq"
        exit 1
    fi
    if ! $(docker compose version &> /dev/null); then
        echo >&2 "Please install Docker Compose V2"
        exit 1
    fi
}

function corretto_jdk_link() {
    local release="${1}"
    local arch

    case "${2}" in
        arm64) arch=aarch64 ;;
        amd64) arch=x64 ;;
        *)
            echo "${2} is not supported for Docker image" >&2
            exit 1
            ;;
    esac

    echo "https://corretto.aws/downloads/resources/${release}/amazon-corretto-${release}-linux-${arch}.tar.gz"
}

check_environment

if [ -n "$TRINO_GATEWAY_VERSION" ]; then
    echo "🎣 Downloading Trino Gateway server artifact for release version ${TRINO_GATEWAY_VERSION}"
    "${SOURCE_DIR}/mvnw" -C dependency:get -Dtransitive=false -Dartifact="io.trino.gateway:gateway-ha:${TRINO_GATEWAY_VERSION}:jar:jar-with-dependencies"
    local_repo=$("${SOURCE_DIR}/mvnw" -B help:evaluate -Dexpression=settings.localRepository -q -DforceStdout)
    trino_gateway_ha="$local_repo/io/trino/gateway/gateway-ha/${TRINO_GATEWAY_VERSION}/gateway-ha-${TRINO_GATEWAY_VERSION}-jar-with-dependencies.jar"
    chmod +x "$trino_gateway_ha"
elif [ -n "$TRINO_GATEWAY_JAR" ]; then
    jar_name="$(basename "$TRINO_GATEWAY_JAR")"
    if [[ ! -f "$TRINO_GATEWAY_JAR" || "$jar_name" != gateway-ha-?*-jar-with-dependencies.jar ]]; then
        echo >&2 "TRINO_GATEWAY_JAR must name an existing gateway-ha-<version>-jar-with-dependencies.jar, got: ${TRINO_GATEWAY_JAR}"
        exit 1
    fi
    TRINO_GATEWAY_VERSION="${jar_name#gateway-ha-}"
    TRINO_GATEWAY_VERSION="${TRINO_GATEWAY_VERSION%-jar-with-dependencies.jar}"
    echo "📦 Using prebuilt Trino Gateway artifact ${TRINO_GATEWAY_JAR} with version ${TRINO_GATEWAY_VERSION}"
    trino_gateway_ha="$TRINO_GATEWAY_JAR"
else
    TRINO_GATEWAY_VERSION=$("${SOURCE_DIR}/mvnw" -f "${SOURCE_DIR}/pom.xml" --quiet help:evaluate -Dexpression=project.version -DforceStdout)
    echo "🎯 Using currently built artifacts from the gateway-ha module with version ${TRINO_GATEWAY_VERSION}"
    trino_gateway_ha="${SOURCE_DIR}/gateway-ha/target/gateway-ha-${TRINO_GATEWAY_VERSION}-jar-with-dependencies.jar"
fi

echo "🧱 Preparing the image build context directory"
WORK_DIR="$(mktemp -d)"
GATEWAY_WORK_DIR="${WORK_DIR}/gateway-ha"
mkdir "${GATEWAY_WORK_DIR}"
cp "$trino_gateway_ha" "${GATEWAY_WORK_DIR}/gateway-ha-jar-with-dependencies.jar"
cp -R bin "${GATEWAY_WORK_DIR}"
cp "${SCRIPT_DIR}/Dockerfile" "${WORK_DIR}"

TAG_PREFIX="trino-gateway:${TRINO_GATEWAY_VERSION}"
#version file is used by the Helm chart test
echo "${TRINO_GATEWAY_VERSION}" > "${SOURCE_DIR}"/trino-gateway-version.txt

TRINO_GATEWAY_BASE_IMAGE=${TRINO_GATEWAY_BASE_IMAGE:-'redhat/ubi10-micro:latest'}
TRINO_GATEWAY_BUILD_IMAGE=${TRINO_GATEWAY_BUILD_IMAGE:-'redhat/ubi10:latest'}

IMAGE_LABEL_ARGS=()
if [[ -n "${TRINO_GATEWAY_IMAGE_SOURCE:-}" ]]; then
    IMAGE_LABEL_ARGS+=(--label "org.opencontainers.image.source=${TRINO_GATEWAY_IMAGE_SOURCE}")
    IMAGE_LABEL_ARGS+=(--label "org.opencontainers.image.revision=${TRINO_GATEWAY_IMAGE_REVISION:?Image revision is required}")
    IMAGE_LABEL_ARGS+=(--label "org.opencontainers.image.licenses=Apache-2.0")
fi

for arch in "${ARCHITECTURES[@]}"; do
    echo "🫙  Building the image for $arch with Corretto JDK release ${CORRETTO_RELEASE}"
    jdk_download_link=$(corretto_jdk_link "${CORRETTO_RELEASE}" "${arch}")
    DOCKER_BUILDKIT=1 \
    docker build \
        "${WORK_DIR}" \
        ${IMAGE_LABEL_ARGS[@]+"${IMAGE_LABEL_ARGS[@]}"} \
        --pull \
        --build-arg JDK_VERSION="${CORRETTO_RELEASE}" \
        --build-arg JDK_DOWNLOAD_LINK="${jdk_download_link}" \
        --build-arg TRINO_GATEWAY_BASE_IMAGE="${TRINO_GATEWAY_BASE_IMAGE}" \
        --build-arg TRINO_GATEWAY_BUILD_IMAGE="${TRINO_GATEWAY_BUILD_IMAGE}" \
        --platform "linux/$arch" \
        --load \
        -f Dockerfile \
        -t "${TAG_PREFIX}-$arch"
    if [[ -n "${TRINO_GATEWAY_OCI_OUTPUT_DIR:-}" ]]; then
        # Same build from cache, exported as an OCI layout tarball so a
        # publisher can assemble a standards-compliant multi-arch index.
        # The OCI exporter needs a docker-container BuildKit builder (the
        # default docker driver refuses it); --load above keeps the tested
        # image in the daemon with either driver.
        mkdir -p "${TRINO_GATEWAY_OCI_OUTPUT_DIR}"
        DOCKER_BUILDKIT=1 \
        docker build \
            "${WORK_DIR}" \
            ${IMAGE_LABEL_ARGS[@]+"${IMAGE_LABEL_ARGS[@]}"} \
            --build-arg JDK_VERSION="${CORRETTO_RELEASE}" \
            --build-arg JDK_DOWNLOAD_LINK="${jdk_download_link}" \
            --build-arg TRINO_GATEWAY_BASE_IMAGE="${TRINO_GATEWAY_BASE_IMAGE}" \
            --build-arg TRINO_GATEWAY_BUILD_IMAGE="${TRINO_GATEWAY_BUILD_IMAGE}" \
            --platform "linux/$arch" \
            --provenance=false \
            --sbom=false \
            --output "type=oci,dest=${TRINO_GATEWAY_OCI_OUTPUT_DIR}/${arch}.tar" \
            -f Dockerfile
    fi
done

echo "🧹 Cleaning up the build context directory"
rm -r "${WORK_DIR}"

echo "🏃 Testing built images"
source container-test.sh

for arch in "${ARCHITECTURES[@]}"; do
    test_container "${TAG_PREFIX}-$arch" "linux/$arch" "${SCRIPT_DIR}/docker-compose.yml" "trino-gateway" "postgres"
    docker image inspect -f '🚀 Built {{.RepoTags}} {{.Id}}' "${TAG_PREFIX}-$arch"
done
