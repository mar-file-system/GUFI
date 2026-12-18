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

# Populate both spread-tree configuration databases.
CONFIG=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(dirname "${CONFIG}")
SWHOME="${HOME}/.local"
SQLITE_VEC="${SWHOME}/sqlite-vec/lib/vec0"

export PATH="${SWHOME}/sqlite3/bin:${PATH}"

cd "${CONFIG}"

sql_quote() {
    if [[ "$1" == *$'\n'* ]] || [[ "$1" == *$'\r'* ]]; then
        echo "Error: SQL value contains a newline" 1>&2
        return 1
    fi

    printf "'%s'" "${1//\'/\'\'}"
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

generate_sql() {
    local input="$1"
    local output="$2"
    local line

    : > "${output}"
    while IFS= read -r line || [[ -n "${line}" ]]; do
        if [[ "${line}" == '.load "@SQLITE_VEC@"' ]]; then
            printf '.load %s\n' "$(sqlite_dot_quote "${SQLITE_VEC}")" >> "${output}"
        else
            printf '%s\n' "${line}" >> "${output}"
        fi
    done < "${input}"
}

# SQLite does not expand environment variables in .load commands, so generate
# both SQL files with the current user's literal absolute sqlite-vec path.
generate_sql extdb_schema.sql.in extdb_schema.sql
generate_sql shard_to_extdb.sql.in shard_to_extdb.sql

sqlite3 fsid.db <<SQL
BEGIN;

DELETE FROM fs WHERE id == 'workflowTest3';
INSERT INTO fs
VALUES (
    'workflowTest3',
    $(sql_quote "${ROOT}/src"),
    $(sql_quote "${ROOT}/idx/src"),
    'Linux',
    'workflowTest3 GUFI index and VaultIQ external data'
);

COMMIT;
SQL

sqlite3 extdbprefix.db <<SQL
BEGIN;

DELETE FROM extdb WHERE prefix == 'extdb';
INSERT INTO extdb
VALUES (
    'extdb',
    $(sql_quote "${ROOT}/generated-spread-tree"),
    $(sql_quote "${HOME}/GUFI/build/scripts/spread_tree/gufi_spread_shard_path.sh"),
    $(sql_quote "${CONFIG}/copy_to_shard.sh"),
    $(sql_quote "${CONFIG}/extdb_schema.sql"),
    $(sql_quote "${CONFIG}/shard_to_extdb.sql")
);

COMMIT;
SQL
