#!/usr/bin/env bash
##
## Copyright © contributors to CloudNativePG, established as
## CloudNativePG a Series of LF Projects, LLC.
##
## Licensed under the Apache License, Version 2.0 (the "License");
## you may not use this file except in compliance with the License.
## You may obtain a copy of the License at
##
##     http://www.apache.org/licenses/LICENSE-2.0
##
## Unless required by applicable law or agreed to in writing, software
## distributed under the License is distributed on an "AS IS" BASIS,
## WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
## See the License for the specific language governing permissions and
## limitations under the License.
##
## SPDX-License-Identifier: Apache-2.0
##

set -euo pipefail

# Keep the release and CI signing policies intact, including recursive CI
# signatures. Fall back to Sigstore's TUF-provided Rekor v2 configuration
# only for persistent server errors uploading to the public v1 log.
flags=()
if [[ ${1:-} == --recursive ]]; then
    flags+=(--recursive)
    shift
fi
(( $# > 0 )) || exit 2
log=$(mktemp)
config=$(mktemp)
trap 'rm -f "$log" "$config"' EXIT
for image in "$@"; do
    args=("${flags[@]}")
    [[ $image =~ @sha256:[a-f0-9]{64}$ ]] || exit 2
    for attempt in 1 2 3; do
        if cosign sign --yes "${args[@]}" "$image" 2>&1 | tee "$log"; then
            break
        fi
        if (( attempt == 3 )) || ! grep -Eq 'https://rekor\.sigstore\.dev/api/v1/log/entries.*status 5[0-9]{2}' "$log"; then
            exit 1
        fi
        if (( attempt == 2 )); then
            echo "Rekor v1 is unavailable. Using Sigstore's Rekor v2 signing configuration." >&2
            cosign signing-config create --with-default-rekor-v2 --out "$config"
            args+=(--signing-config "$config")
        fi
        sleep 5
    done
done
