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

# Keep the release and CI signing policies intact. Only retry temporary
# transparency log failures, without rebuilding or changing the digest.
flags=()
if [[ ${1:-} == --recursive ]]; then
    flags+=(--recursive)
    shift
fi
(( $# > 0 )) || exit 2
log=$(mktemp)
trap 'rm -f "$log"' EXIT
for image in "$@"; do
    [[ $image =~ @sha256:[a-f0-9]{64}$ ]] || exit 2
    for delay in 5 10 20 40 60 0; do
        if cosign sign --yes "${flags[@]}" "$image" 2>&1 | tee "$log"; then
            break
        fi
        if (( delay == 0 )) || ! grep -Eq 'https://rekor\.sigstore\.dev/api/v1/log/entries.*status 5[0-9]{2}' "$log"; then
            exit 1
        fi
        echo "Rekor returned a server error. Retrying this image in ${delay}s." >&2
        sleep "$delay"
    done
done
