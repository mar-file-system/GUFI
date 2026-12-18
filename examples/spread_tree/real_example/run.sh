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

# End-to-end setup and integration test for the data.
# Derive all locations from this script so the directory can be relocated.
CONFIG=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
GUFI_SOURCE="${HOME}/GUFI"
BUILD="${GUFI_SOURCE}/build"
SWHOME="${HOME}/.local"
SQLITE_BIN="${SWHOME}/sqlite3/bin"
LLAMA_LIB="${SWHOME}/llama.cpp/lib"
THREADS=$(nproc --all)

export PATH="${SQLITE_BIN}:${BUILD}/src:${BUILD}/scripts/spread_tree:${PATH}"
export LD_LIBRARY_PATH="${LLAMA_LIB}:${LD_LIBRARY_PATH:-}"

# Run with paths relative to this script's directory.
cd "${CONFIG}"

cleanup() {
    rm -rf "${CONFIG}/spread-tree-locks"
}
trap cleanup EXIT

# Remove only artifacts owned by this workflow so each test starts clean.
rm -rf "${CONFIG}/../generated-spread-tree" "${CONFIG}/spread-tree-locks"
find "${CONFIG}/../idx/src" -type f -name 'extdb*.db' -delete

# Create the reusable configuration databases from GUFI's canonical schemas.
"${BUILD}/scripts/spread_tree/gufi_spread_configs.sh" \
    "${BUILD}/scripts/spread_tree/fsid.sql" \
    fsid.db \
    "${BUILD}/scripts/spread_tree/extdbprefix.sql" \
    extdbprefix.db

# Populate both configuration databases with this filesystem and prefix.
./setup.sh

# Build the default inode-bucketed spread tree. Multiple entries may share a
# shard; GUFI serializes writes to each shard with flock.
mkdir -p spread-tree-locks
"${BUILD}/scripts/spread_tree/gufi_spread_tree.sh" \
    -n "${THREADS}" \
    --flock-dir spread-tree-locks \
    fsid.db \
    extdbprefix.db \
    workflowTest3 \
    extdb

# Copy shard rows into external databases adjacent to GUFI directory DBs.
"${BUILD}/scripts/spread_tree/gufi_spread_to_extdb.sh" \
    -n "${THREADS}" \
    fsid.db \
    extdbprefix.db \
    workflowTest3 \
    extdb

# Print configuration rows and generated database paths as final diagnostics.
sqlite3 fsid.db "SELECT * FROM fs;"
sqlite3 extdbprefix.db "SELECT * FROM extdb;"
find "${CONFIG}/../generated-spread-tree" -type f -name '*.db' -print | sort
find "${CONFIG}/../idx/src" -type f -name 'extdb*.db' -print | sort

# Verify that public external data and JSON metadata can be retrieved through
# the GUFI index and the ext_bm25_v view.
gufi_query \
    -d '|' \
    -n "${THREADS}" \
    -I "CREATE TABLE external_bm25(inode INTEGER, outer_file_uuid TEXT, asset_id TEXT, chunk_sequence INTEGER, page_start INTEGER, file_metadata TEXT, indexing_provenance TEXT);" \
    --external-copy "extdb.*" "INSERT INTO external_bm25 SELECT inode, outer_file_uuid, asset_id, chunk_sequence, page_start, file_metadata, indexing_provenance FROM ext_bm25_v WHERE asset_id = (SELECT asset_id FROM ext_bm25_v ORDER BY asset_id LIMIT 1);" \
    -E "SELECT rpath(sname, sroll, name), external_bm25.outer_file_uuid, external_bm25.asset_id, external_bm25.chunk_sequence, json_extract(external_bm25.file_metadata, '$.title'), json_extract(external_bm25.file_metadata, '$.page_count'), json_extract(external_bm25.indexing_provenance, '$.schema_version'), json_extract(external_bm25.indexing_provenance, '$.semantic'), json_extract(external_bm25.indexing_provenance, '$.contextual'), json_extract(external_bm25.indexing_provenance, '$.bm25'), json_extract(external_bm25.indexing_provenance, '$.keywords') FROM vrpentries JOIN external_bm25 ON vrpentries.inode == external_bm25.inode WHERE external_bm25.page_start == 1; DELETE FROM external_bm25;" \
    "${CONFIG}/../idx/src"

# Verify vector data was transferred through the ext_vectors_v view.
gufi_query \
    -d '|' \
    -n "${THREADS}" \
    -I "CREATE TABLE external_vectors(inode INTEGER, outer_file_uuid TEXT, asset_id TEXT, page_number INTEGER, vector_mechanism TEXT, vector_model_name TEXT);" \
    --external-copy "extdb.*" "INSERT INTO external_vectors SELECT inode, outer_file_uuid, asset_id, page_number, vector_mechanism, vector_model_name FROM ext_vectors_v WHERE asset_id = (SELECT asset_id FROM ext_vectors_v ORDER BY asset_id LIMIT 1);" \
    -E "SELECT rpath(sname, sroll, name), external_vectors.outer_file_uuid, external_vectors.asset_id, external_vectors.vector_mechanism, external_vectors.vector_model_name FROM vrpentries JOIN external_vectors ON vrpentries.inode == external_vectors.inode WHERE external_vectors.page_number == 1; DELETE FROM external_vectors;" \
    "${CONFIG}/../idx/src"
