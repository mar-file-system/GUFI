#!/usr/bin/env bash
# This file is part of GUFI, which is part of MarFS, which is released
# under the BSD license.
#
#
# Copyright (c) 2017, Los Alamos National Security (LANS), LLC
# All rights reserved.
#
# Redistribution and use in source and binary forms, with or without modification,
# are permitted provided that the following conditions are met:
#
# 1. Redistributions of source code must retain the above copyright notice, this
# list of conditions and the following disclaimer.
#
# 2. Redistributions in binary form must reproduce the above copyright notice,
# this list of conditions and the following disclaimer in the documentation and/or
# other materials provided with the distribution.
#
# 3. Neither the name of the copyright holder nor the names of its contributors
# may be used to endorse or promote products derived from this software without
# specific prior written permission.
#
# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
# ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
# IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT,
# INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
# BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
# DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF
# LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE
# OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF
# ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
#
#
# From Los Alamos National Security, LLC:
# LA-CC-15-039
#
# Copyright (c) 2017, Los Alamos National Security, LLC All rights reserved.
# Copyright 2017. Los Alamos National Security, LLC. This software was produced
# under U.S. Government contract DE-AC52-06NA25396 for Los Alamos National
# Laboratory (LANL), which is operated by Los Alamos National Security, LLC for
# the U.S. Department of Energy. The U.S. Government has rights to use,
# reproduce, and distribute this software.  NEITHER THE GOVERNMENT NOR LOS
# ALAMOS NATIONAL SECURITY, LLC MAKES ANY WARRANTY, EXPRESS OR IMPLIED, OR
# ASSUMES ANY LIABILITY FOR THE USE OF THIS SOFTWARE.  If software is
# modified to produce derivative works, such modified software should be
# clearly marked, so as not to confuse it with the version available from
# LANL.
#
# THIS SOFTWARE IS PROVIDED BY LOS ALAMOS NATIONAL SECURITY, LLC AND CONTRIBUTORS
# "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO,
# THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
# ARE DISCLAIMED. IN NO EVENT SHALL LOS ALAMOS NATIONAL SECURITY, LLC OR
# CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL,
# EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT
# OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
# INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
# CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING
# IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY
# OF SUCH DAMAGE.



set -e

# Merge the VaultIQ rows associated with one GUFI entry into the unified schema
# of its inode-bucketed shard. GUFI supplies the path, inode, and mtime; the
# matching ext_assets row supplies VaultIQ's existing file hash.
if [[ "$#" -lt 5 ]]; then
    echo "Syntax: $0 shard fsid entry inode mtime" 1>&2
    exit 1
fi

CONFIG=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(dirname "${CONFIG}")

SHARD="$1"
ENTRY="$3"
INODE="$4"
MTIME="$5"
SWHOME="${HOME}/.local"
SQLITE_BIN="${SWHOME}/sqlite3/bin"
LLAMA_LIB="${SWHOME}/llama.cpp/lib"
SQLITE_VEC="${SWHOME}/sqlite-vec/lib/vec0"

export PATH="${SQLITE_BIN}:${PATH}"
export LD_LIBRARY_PATH="${LLAMA_LIB}:${LD_LIBRARY_PATH:-}"

if [[ ! "${INODE}" =~ ^[0-9]+$ ]] || [[ ! "${MTIME}" =~ ^-?[0-9]+$ ]]; then
    echo "Error: Invalid inode or mtime for GUFI entry" 1>&2
    echo "  path:  ${ENTRY}" 1>&2
    echo "  inode: ${INODE}" 1>&2
    echo "  mtime: ${MTIME}" 1>&2
    exit 1
fi

sql_quote() {
    if [[ "$1" == *$'\n'* ]] || [[ "$1" == *$'\r'* ]]; then
        echo "Error: SQL value contains a newline" 1>&2
        return 1
    fi

    printf "'%s'" "${1//\'/\'\'}"
}

sqlite_uri_path() {
    local value="$1"
    value=${value//%/%25}
    value=${value//\?/%3F}
    value=${value//#/%23}
    printf '%s' "${value}"
}

sqlite_dot_quote() {
    if [[ "$1" == *$'\n'* ]] || [[ "$1" == *$'\r'* ]]; then
        echo "Error: SQLite dot-command value contains a newline" 1>&2
        return 1
    fi

    local value=${1//\\/\\\\}
    value=${value//\"/\\\"}
    printf '"%s"' "${value}"
}

declare -A matches=()

# Existing VaultIQ spread-tree GUFI metadata records the source database for
# each GUFI inode and mtime. Collect all matching rows from every candidate,
# then reduce them to distinct source-database/file-hash pairs.
shopt -s nullglob
for source_gufi in "${ROOT}"/spreadtree/*/*/vault/gufi.db; do
    if ! query_results=$(sqlite3 "${source_gufi}" \
        "SELECT DISTINCT outer_file_uuid FROM ext_assets WHERE (inode == ${INODE}) AND (mtime == ${MTIME}) AND (outer_file_uuid IS NOT NULL);"); then
        echo "Error: Could not search ${source_gufi}" 1>&2
        exit 1
    fi

    while IFS= read -r source_file_hash; do
        if [[ -n "${source_file_hash}" ]]; then
            matches["${source_gufi}"$'\x1f'"${source_file_hash}"]=1
        fi
    done <<< "${query_results}"
done

if (( ${#matches[@]} != 1 )); then
    if (( ${#matches[@]} == 0 )); then
        reason="No VaultIQ database for GUFI entry"
    else
        reason="Ambiguous VaultIQ databases for GUFI entry"
    fi

    echo "Error: ${reason}" 1>&2
    echo "  path:  ${ENTRY}" 1>&2
    echo "  inode: ${INODE}" 1>&2
    echo "  mtime: ${MTIME}" 1>&2
    for match in "${!matches[@]}"; do
        echo "  candidate database: ${match%%$'\x1f'*}" 1>&2
        echo "  candidate file hash: ${match#*$'\x1f'}" 1>&2
    done
    exit 1
fi

match=${!matches[@]}
gufi_db=${match%%$'\x1f'*}
source_file_hash=${match#*$'\x1f'}

if [[ ! -f "${gufi_db}" ]]; then
    echo "Error: No VaultIQ database for GUFI entry" 1>&2
    echo "  path:  ${ENTRY}" 1>&2
    echo "  inode: ${INODE}" 1>&2
    echo "  mtime: ${MTIME}" 1>&2
    exit 1
fi

quoted_file_hash=$(sql_quote "${source_file_hash}")

if [[ ! -s "${SHARD}" ]]; then
    sqlite3 "${SHARD}" < "${CONFIG}/extdb_schema.sql"
fi

sql_file="${SHARD}.$$.merge.sql"
trap 'rm -f "${sql_file}"' EXIT

# Attach gufi.db directly as the source. No intermediate snapshot file is
# created; the shard is the destination and gufi.db is the read-only source.
# Ignore WAL, SHM, and journal sidecar files - only the main database is read.
gufi_db_uri="file:$(sqlite_uri_path "${gufi_db}")?mode=ro&immutable=1"

{
    echo "BEGIN IMMEDIATE;"
    printf 'ATTACH %s AS source;\n' "$(sql_quote "${gufi_db_uri}")"
    # ext_assets.outer_file_uuid is VaultFiles.file_hash. Follow that key
    # through the file-scoped public virtual tables. Tables with
    # no file relationship are intentionally not copied for each file.
    echo "INSERT INTO ext_assets (inode,mtime,extra_info,outer_file_uuid,asset_id,component_type,member_path_json,file_metadata,indexing_provenance,mimetype,asset_route) SELECT inode,mtime,extra_info,outer_file_uuid,asset_id,component_type,member_path_json,file_metadata,indexing_provenance,mimetype,asset_route FROM source.ext_assets WHERE outer_file_uuid == ${quoted_file_hash};"
    echo "INSERT INTO ext_bm25 (inode,mtime,extra_info,outer_file_uuid,asset_id,chunk_sequence,start_position,end_position,page_start,page_end,audio_start_sec,video_start_sec,video_end_sec,content) SELECT inode,mtime,extra_info,outer_file_uuid,asset_id,chunk_sequence,start_position,end_position,page_start,page_end,audio_start_sec,video_start_sec,video_end_sec,content FROM source.ext_bm25 WHERE outer_file_uuid == ${quoted_file_hash};"
    echo "INSERT INTO ext_vectors (inode,mtime,extra_info,outer_file_uuid,asset_id,embedding_id,chunk_id,vector_mechanism,vector_model_name,vector_native_dimensions,vector_stored_dimensions,page_number,audio_start_sec,video_start_sec,video_end_sec,chunk_content,chunk_prefix,chunk_overlap,embedding) SELECT inode,mtime,extra_info,outer_file_uuid,asset_id,embedding_id,chunk_id,vector_mechanism,vector_model_name,vector_native_dimensions,vector_stored_dimensions,page_number,audio_start_sec,video_start_sec,video_end_sec,chunk_content,chunk_prefix,chunk_overlap,embedding FROM source.ext_vectors WHERE outer_file_uuid == ${quoted_file_hash};"
    echo "COMMIT;"
} > "${sql_file}"

if ! {
    printf '.load %s\n' "$(sqlite_dot_quote "${SQLITE_VEC}")"
    cat "${sql_file}"
} | sqlite3 "${SHARD}"; then
    echo "Error: Collision or schema merge failure" 1>&2
    echo "  source: ${gufi_db}" 1>&2
    echo "  shard:  ${SHARD}" 1>&2
    exit 1
fi

rm -f "${sql_file}"
trap - EXIT
