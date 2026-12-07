#!/bin/bash
#
# Copyright 2020 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

[ -z "${BASH_VERSION:-}" ] && exec /bin/bash "$0" "$@"
base_SHA=80d7d869af1137a89e83f67f70155ba9d3c91214c5a0455da031cf352cb99f1f
cpp_SHA=387ad401e141aa7cf81deb0edd35cee5229a5e89428a6fdf32d1f182daa749f1
csharp_SHA=699796d9d635f7982f7e52be6a2c5a94f1e5d71fd730e4e4b1aa46b607bb0d43
go_SHA=e46d5469e289b9ccaf3d993c140bfbc17c33181f431feb14d80ea278b3a3b208
java_SHA=2ca75bda723040c34ca4a109c23afd88d816977d45ba566dfaf5158786d44db2
nodejs_SHA=514cd6cf58b8c27eac8e2b218f8a191ffa6eea5646d41a3189370d3497ae4495
php_SHA=87e7d5bdbcec18824a21cd87b51e0f4771630ae4c38ee9476f3aade83fbfc707
py_SHA=0bd619d2aa03011702242df6e933a50d5590d91b96785ef68d37b862aa4255df
ruby_SHA=9ab5becc1f71b996d1adf4f37733e07d0d82fbf2a6bdee51a2f493037b42948e

if [[ "$#" -eq 0 ]]; then
  echo "Running client library integration tests."
  DOCKER_ARGS="";
  DOCKER_CMD_INTEGRATION_TESTS="build/kokoro/gcp_ubuntu/integration_tests.sh"
  DOCKER_CMD_BUILD_AND_TEST="build/kokoro/gcp_ubuntu/build_and_test.sh"
elif [[ "$#" -eq 1 ]] && [[ "$1" = "--debug" ]]; then
  echo "Launching in integration test debug environment."
  # If '--debug' is specified, the script launches an interactive shell in the
  # integration test environment. This is useful for debugging integration test
  # failures. Tests can be run by setting the CLIENT_INTEGRATION_TESTS
  # environment variable and running the build.sh
  DOCKER_ARGS="-it"
  DOCKER_CMD_INTEGRATION_TESTS=""
  DOCKER_CMD_BUILD_AND_TEST=""
else
  echo "Invalid arguments to script: $@"
  echo "Usage: docker_test.sh [--debug]"
fi

# Fail on any error.
set -e

# Start echoing all the commands so they show in the log.
set -x

declare OUTPUT_DIR=""
declare LOG_DIR=""
declare SRC_DIR=""
# Account for in-Kokoro or not.
if [[ -n "${KOKORO_ARTIFACTS_DIR}" ]]; then
  # Switch to source root.
  SRC_DIR="${KOKORO_ARTIFACTS_DIR}/git/cloud-spanner-emulator"
  cd $SRC_DIR
  # On kokoro, script runs inside a Docker container as root, so place
  # gcloud config under KOKORO_ARTIFACTS_DIR so sibling containers can mount it.
  GCLOUD_CONFIG_DIR="${KOKORO_ARTIFACTS_DIR}/.config/gcloud"
  mkdir -p "${GCLOUD_CONFIG_DIR}"
  if [[ -d "${HOME}/.config/gcloud" ]]; then
    cp -r "${HOME}/.config/gcloud/." "${GCLOUD_CONFIG_DIR}/"
  fi
  export CLOUDSDK_CONFIG="${GCLOUD_CONFIG_DIR}"
  OUTPUT_DIR="${KOKORO_ARTIFACTS_DIR}"
  # Create test log directory.
  LOG_DIR="${KOKORO_ARTIFACTS_DIR}/logs"
  mkdir -p "${LOG_DIR}"
else
  # If running locally, this should be executed from the cloud-spanner-emulator
  # directory.
  SRC_DIR=$PWD
  # When running locally, you may have to use Docker with sudo, in which case,
  # the non-sudo user's gcloud config should be used, instead of the root
  # users's gcloud config.
  GCLOUD_CONFIG_DIR=$(eval echo ~$(logname))/.config/gcloud
  OUTPUT_DIR=$(mktemp -d)
  # Create test log directory.
  LOG_DIR=$(mktemp -d)
fi
if [[ -n "${KOKORO_HOST_ROOT_DIR}" ]]; then
  HOST_GCLOUD_CONFIG_DIR="${GCLOUD_CONFIG_DIR/#$KOKORO_ROOT_DIR/$KOKORO_HOST_ROOT_DIR}"
  HOST_SRC_DIR="${SRC_DIR/#$KOKORO_ROOT_DIR/$KOKORO_HOST_ROOT_DIR}"
  HOST_LOG_DIR="${LOG_DIR/#$KOKORO_ROOT_DIR/$KOKORO_HOST_ROOT_DIR}"
else
  HOST_GCLOUD_CONFIG_DIR="${GCLOUD_CONFIG_DIR}"
  HOST_SRC_DIR="${SRC_DIR}"
  HOST_LOG_DIR="${LOG_DIR}"
fi
echo "Placing results in: ${OUTPUT_DIR}"
echo "Placing logs in: ${LOG_DIR}"
echo "Using src directory: ${SRC_DIR}"

cleanup() {
  # Remove Bazel convenience symlinks created inside the bind-mounted /src
  # directory. Kokoro on RBE rejects build outputs containing symlinks to
  # absolute paths (e.g., /root/.cache/bazel/...).
  if [[ -n "${SRC_DIR}" && -d "${SRC_DIR}" ]]; then
    find "${SRC_DIR}" -maxdepth 1 -name 'bazel-*' -type l -delete || true
  fi
}
trap cleanup EXIT

readonly BASE_DOCKER_IMAGE=gcr.io/cloud-spanner-emulator-builder/build-base@sha256:${base_SHA}
readonly CACHE_BUCKET="cloud-spanner-emulator-builder-bazel-cache"
echo "Client integration tests to run: ${CLIENT_INTEGRATION_TESTS}"

# Activate our GCloud credentials with docker to allow GCR access.
yes | gcloud auth configure-docker

echo "--------------------------------------------------------------------"
if [[ "$#" -eq 0 ]]; then
REMOTE_CACHE="https://storage.googleapis.com/${CACHE_BUCKET}/${BASE_DOCKER_IMAGE}"
container_id=$(docker create $DOCKER_ARGS \
    --env CC="/usr/bin/gcc" \
    --env CXX="/usr/bin/g++" \
    --env GCLOUD_DIR="/usr/bin" \
    --env CLIENT_LIB_DIR="/root/clients" \
    --env COPY_LOGS_TO="/logs" \
    --env REMOTE_CACHE="${REMOTE_CACHE}" \
    --env KOKORO_ARTIFACTS_DIR="${KOKORO_ARTIFACTS_DIR}" \
    --env EMULATOR_SRC_DIR="/src" \
    --volume "${HOST_GCLOUD_CONFIG_DIR}:/root/.config/gcloud" \
    --volume "${HOST_SRC_DIR}:/src" \
    --volume "${HOST_LOG_DIR}:/logs" \
    --workdir "/src" \
    --entrypoint="/bin/bash" \
    --env PATH="$PATH:/usr/local/bin" \
    ${BASE_DOCKER_IMAGE} ${DOCKER_CMD_BUILD_AND_TEST})
docker start -a "$container_id"
docker wait "$container_id"
docker cp "$container_id":/src/bazel-bin/binaries/gateway_main_/gateway_main ${SRC_DIR}
docker cp "$container_id":/src/bazel-bin/binaries/emulator_main ${SRC_DIR}
docker cp "$container_id":/usr/lib/x86_64-linux-gnu/libstdc++.so.6 ${SRC_DIR}
docker rm "$container_id"
fi

IFS=','
for client in $CLIENT_INTEGRATION_TESTS
 do
    if [[ $client == "go" ]]; then
      SHA=$go_SHA
    elif [[ $client == "java" ]]; then
      SHA=$java_SHA
    elif [[ $client == "cpp" ]]; then
      SHA=$cpp_SHA
    elif [[ $client == "php" ]]; then
      SHA=$php_SHA
    elif [[ $client == "csharp" ]]; then
      SHA=$csharp_SHA
    elif [[ $client == "ruby" ]]; then
      SHA=$ruby_SHA
    elif [[ $client == "nodejs" ]]; then
      SHA=$nodejs_SHA
    elif [[ $client == "py" ]]; then
      SHA=$py_SHA
    else
    echo "Unrecognized client: \"${client}\"."
    fi
    DOCKER_IMAGE=gcr.io/cloud-spanner-emulator-builder/build-integration-${client}@sha256:${SHA}
    docker run $DOCKER_ARGS \
      --env CC="/usr/bin/gcc" \
      --env CXX="/usr/bin/g++" \
      --env GCLOUD_DIR="/usr/bin" \
      --env CLIENT_LIB_DIR="/root/clients" \
      --env COPY_LOGS_TO="/logs" \
      --env KOKORO_ARTIFACTS_DIR="${KOKORO_ARTIFACTS_DIR}" \
      --env CLIENT_INTEGRATION_TESTS="${client}" \
      --env EMULATOR_SRC_DIR="/src" \
      --env LD_LIBRARY_PATH="/src" \
      --volume "${HOST_GCLOUD_CONFIG_DIR}:/root/.config/gcloud" \
      --volume "${HOST_SRC_DIR}:/src" \
      --volume "${HOST_LOG_DIR}:/logs" \
      --workdir "/src" \
      --entrypoint="/bin/bash" \
      ${DOCKER_IMAGE} ${DOCKER_CMD_INTEGRATION_TESTS}
 done
