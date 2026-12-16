#!@Python3_SHEBANG@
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



import argparse
import glob
import grp
import os
import pathlib
import pwd
import re
import subprocess
import sys
import time

from shlex import quote as sanitize

VERSION = '@VERSION_STRING@'

# how many 1024s to multiply together
SIZE_EXPONENTS = {
    'K':   1,
    'M':   2,
    'G':   3,
    'T':   4,
    'P':   5,
    'E':   6,
    # 'Z':   7,
    # 'Y':   8,
}

SIZES = [
#   1024  1000  1024
    'K',  'KB', 'KiB',
    'M',  'MB', 'MiB',
    'G',  'GB', 'GiB',
    'T',  'TB', 'TiB',
    'P',  'PB', 'PiB',
    'E',  'EB', 'EiB',
    # uint64_t can't go this high
    # 'Z',  'ZB', 'ZiB',
    # 'Y',  'YB', 'YiB',
]

FULL_TIME = 'full-iso'
LOCALE = 'locale'
TIME_STYLES = {
    FULL_TIME  : '%F %T %z',
    'long-iso' : '%F %T',
    'iso'      : '%m-%d %R',
    LOCALE     : '%b  %e %H:%M',
}

# 365.2425 * 24 * 60 * 60 seconds per year
SIX_MONTHS_IN_SECONDS = int(365.2425 * 24 * 60 * 60 / 2)

def timestyle_col(ts_col, now = int(time.time())):
    # older than 6 months
    old = 'strftime(\'%b  %e  %Y\', {0})'.format(ts_col)

    # younger than 6 months
    new = 'strftime(\'{0}\', {1})'.format(TIME_STYLES[LOCALE], ts_col)

    return 'CASE WHEN ({0} - {1}) > {2} THEN {3} ELSE {4} END'.format(now, ts_col,
                                                                      SIX_MONTHS_IN_SECONDS,
                                                                      old, new)

# sqlite3 types (not defined in standard sqlite3.py)
# https://www.sqlite.org/datatype3.html
# 2. Storage Classes and Datatypes
SQLITE3_NULL    = 'NULL'
SQLITE3_INTEGER = 'INTEGER'
SQLITE3_REAL    = 'REAL'
SQLITE3_TEXT    = 'TEXT'
SQLITE3_BLOB    = 'BLOB'

SQLITE3_IPK     = 'INTEGER PRIMARY KEY'

# 2.1. Boolean Datatype
SQLITE3_FALSE   = 'FALSE'
SQLITE3_TRUE    = 'TRUE'

# others common types that are recognized
SQLITE3_INT     = 'INT'
SQLITE3_INT64   = 'INT64'
SQLITE3_FLOAT   = 'FLOAT'
SQLITE3_DOUBLE  = 'DOUBLE'

# ORDER BY keywords
SQLITE3_ASC     = 'ASC'
SQLITE3_DESC    = 'DESC'

# GUFI
# table names
ENTRIES     = 'entries'
SUMMARY     = 'summary'
PENTRIES    = 'pentries'
XSUMMARY    = 'xsummary'
XPENTRIES   = 'xpentries'
VRSUMMARY   = 'vrsummary'
VRPENTRIES  = 'vrpentries'
VRXSUMMARY  = 'vrxsummary'
VRXPENTRIES = 'vrxpentries'
TREESUMMARY = 'treesummary'

SUMMARY_NAMES = [
    SUMMARY,
    XSUMMARY,
    VRSUMMARY,
    VRXSUMMARY,
]

ENTRIES_NAMES = [
    ENTRIES,
    PENTRIES,
    XPENTRIES,
    VRPENTRIES,
    VRXPENTRIES,
]

# some common column names
LEVEL   = 'level'
INODE   = 'inode'
PINODE  = 'pinode'
PPINODE = 'ppinode'
UID     = 'uid'
GID     = 'gid'

# intermediate and aggregation table names
INTERMEDIATE_NAME = 'intermediate'
AGGREGATE_NAME    = 'aggregate'

# ###############################################
# useful functions for using in ArgumentParser.add_argument(type=function_name)
# to make sure input fits certain criteria
# https://stackoverflow.com/a/14117511
def get_positive(value):
    '''Make sure the value is a positive integer.'''
    ivalue = int(value)
    if ivalue <= 0:
        raise argparse.ArgumentTypeError("{0} is an invalid positive int value".format(value))
    return ivalue

def get_non_negative(value):
    '''Make sure the value is a non-negative integer.'''
    ivalue = int(value)
    if ivalue < 0:
        raise argparse.ArgumentTypeError("{0} is an invalid non-negative int value".format(value))
    return ivalue

def get_char(value):
    '''Make sure the value is a single character.'''
    if len(value) != 1:
        raise argparse.ArgumentTypeError("{0} is not a character".format(value))
    return value

def get_size(value):
    '''Make sure the value matches [+/-]n[bcwkMG].'''
    if not re.match('^[+-]?[0-9]+[bcwkMG]?$', value):
        raise argparse.ArgumentTypeError("{0} is not a valid size".format(value))
    return value

def get_blocksize(value):
    '''Make sure the input is some combination of an optional integer and/or a valid optional unit.'''
    blocksize = re.match(r'^(\+?[0-9]*)({0})?$'.format('|'.join(SIZES)), value)
    if (blocksize is None) or ((blocksize.group(1) != '') and (int(blocksize.group(1)) == 0)):
        raise argparse.ArgumentTypeError('Invalid --block-size argument: \'{0}\''.format(value))
    return value

def get_port(port):
    '''Make sure the value is an integer between 0 and 65536'''

    # pylint: disable=invalid-name

    p = int(port)
    if (p < 0) or (p > 65535):
        raise argparse.ArgumentTypeError("Bad port: {0}".format(p))
    return p

# probably only applicable for gufi_find
def get_mode(mode_str):
    prefix = None
    if mode_str[0] == '-':
        prefix = '-'
        mode_str = mode_str[1:]
    elif mode_str[0] == '/':
        prefix = '/'
        mode_str = mode_str[1:]
    elif mode_str[0] == '+':
        raise argparse.ArgumentTypeError("+mode has been deprecated: {0}".format(mode_str))

    mode = int(mode_str, 8)
    get_non_negative(mode)
    if mode > 0o7777:
        raise argparse.ArgumentTypeError("Invalid mode: {0}".format(mode_str))
    return [prefix, mode]

def get_uid(uid_str):
    '''
    Attempts to convert a string into an integer

    Args:
        uid_str: An integer stored as a string

    Returns:
        The original uid_str
    '''

    int(uid_str)
    return uid_str

def get_user(user):
    '''
    Attempts to convert the input string into a uid

    Args:
        user: A string uid, or username

    Returns:
        An int that is an uid
    '''

    try:
        # use the string as a username
        return pwd.getpwnam(user).pw_uid
    except KeyError:
        return get_uid(user)

def get_gid(grp_str):
    '''
    Attempts to convert the input string to a gid.

    Args:
        grp_str: A number stored as a string

    Returns:
        The original grp_str
    '''

    int(grp_str)
    return grp_str

def get_group(group):
    '''
    Attempts to convert the input string to a gid.

    Args:
        group: A string gid or group name

    Returns:
        An int that is a gid
    '''

    try:
        return grp.getgrnam(group).gr_gid
    except KeyError:
        return get_gid(group)
# ###############################################

def single_quotes(value):
    '''Replace single quotes with 2 single quotes for SQLite 3'''
    return value.replace('\'', '\'\'')

# add this to summary queries to handle rollups
ROLLUP_SUMMARY_WHERE = '''
    CASE level()
        WHEN 0 THEN
            CASE isrolledup
                WHEN 0 THEN FALSE
                WHEN 1 THEN (isroot == 0 AND depth == 1)
            END
        WHEN 1 THEN
            (isroot == 1 AND depth == 0)
    END
'''

def build_query(select, tables, where=None, group_by=None,
                order_by=None, num_results=None, extra=None):
    '''
    Builds a query using arrays of data for each field.
    'select' and 'from_tables' must exist. All other arguments are optional.

    Args:
        select:      columns to SELECT from
        tables:      tables to query FROM
        where:       WHERE conditions
        group_by:    GROUP BY columns
        order_by:    ORDER BY columns
        num_results: number of results to limit by

    Returns:
        A query of the form:

            SELECT columns
            FROM table_names
            WHERE condtions     (optional)
            GROUP BY columns    (optional)
            ORDER BY columns    (optional)
            LIMIT num_results   (optional)
    '''

    # pylint: disable=too-many-arguments,too-many-positional-arguments

    if not select or len(select) == 0 or not tables or len(tables) == 0:
        return ''

    query = 'SELECT {0} FROM {1}'.format(', '.join(select), ', '.join(tables))

    if where and len(where):
        query += ' WHERE ({0})'.format(') AND ('.join(where))

    if group_by and len(group_by):
        query += ' GROUP BY {0}'.format(', '.join(group_by))

    if order_by and len(order_by):
        query += ' ORDER BY {0}'.format(', '.join(order_by))

    if num_results is not None:
        query += ' LIMIT {0}'.format(num_results)

    if extra:
        # want leading space, or would have used str.join
        for sql in extra:
            query += ' {0}'.format(sql)

    return query

# a helper function to show the gufi_query being executed. Helpful for debugging and education.
# use escaping so it can be copy-pasted into a bash shell and executed correctly
def print_query(query_tokens):
    formatted_string = ''
    for index, token in enumerate(query_tokens):
        quoted_token = sanitize(token)
        if token.startswith('-') or index == len(query_tokens)-1:
            formatted_string += ' \\\n    ' + quoted_token
        else:
            formatted_string += ' ' + quoted_token
    print('GUFI query is \n  {0}'.format(formatted_string))
    sys.stdout.flush()

# Note for argparse: short flag first, then long flag

def add_help_version(parser):
    '''
    Call this immediately after creating a parser to add common
    --help and -v/--version flags to the top of the flags list

    Python scripts will not have a -h flag
    '''

    # override help to not use -h
    parser.add_argument('--help',
                        action='help',
                        help='show this help message and exit')

    parser.add_argument('-v', '--version',
                        action='version',
                        version=VERSION)

def add_delim_flag(parser):
    parser.add_argument('--delim',
                        dest='delim',
                        metavar='c',
                        type=get_char,
                        default=' ',
                        help='Delimiter separating output columns')

def add_skip_flag(parser):
    parser.add_argument('--skip-file',
                        dest='skip',
                        metavar='filename',
                        type=str,
                        default=None,
                        help='Name of file containing directory basenames to skip')

def add_verbose_flag(parser):
    parser.add_argument('-V', '--verbose',
                        action='store_true',
                        help='Show the gufi_query being executed')

def add_common_flags(parser):
    '''
    Common GUFI tool flags

    Call this after the last executable-specific parser setting
    '''
    add_delim_flag(parser)
    add_skip_flag(parser)
    add_verbose_flag(parser)

def clean_paths(paths, indexroot, severity='Warning'):
    '''
    Convert input paths to potential index paths

    Globs are expanded if possible
        On failure, prefix the indexroot directly to the original string

    Resolve symlink path components if possible
        On failure, prefix the indexrot directly to this string
    '''

    cwd = pathlib.Path.cwd().resolve()

    cleaned = []

    for path in paths:
        # 1. If the path is empty or '.', just query the indexroot.
        #
        # 2. Expand globs (assume the source tree is accessible locally).
        #
        #    If expanding fails, keep the path string with the glob
        #
        # 3. Resolve any symlinks in the input path using the source
        #    tree (not index) if possible. Note that this is not
        #    realpath - the path is not converted to an absolute path.
        #
        #    If resolving fails, revert to the original path string.
        #
        # 4. Prefix the indexroot.
        #

        # handle special paths
        if path in ['', '.']:
            cleaned += [indexroot]
            continue

        # expand globs
        expanded = glob.glob(path)

        # these paths are still from looking at the source tree, if
        # it is accesible on the machine where the index lives
        src_paths = []

        # dereference symlinks using realpath
        # if resolve fails, take the unresolved path
        if len(expanded) == 0:
            # pylint: disable=fixme
            # FIXME: resolve a path with a glob?
            p = pathlib.Path(path)
            resolved = p.resolve(strict=False)
            if p.is_absolute():
                src_paths += [resolved]
            else:
                try:
                    src_paths += [resolved.relative_to(cwd)] # don't keep absolute path
                except ValueError:
                    print('{0}: Ignoring path "{1}", which is not under index root "{2}"'.format(severity, path, indexroot),
                          file=sys.stderr)
        else:
            for exp in expanded:
                p = pathlib.Path(exp)
                resolved = p.resolve(strict=False)
                if p.is_absolute():
                    src_paths += [resolved]
                else:
                    try:
                        src_paths += [resolved.relative_to(cwd)] # don't keep absolute path
                    except ValueError:
                        print('{0}: Ignoring path "{1}", which is not under index root "{2}"'.format(severity, path, indexroot),
                              file=sys.stderr)

        # prefix indexroot to all paths that the input path expanded to
        for src_path in src_paths:
            # both os.path.join and pathlib.Path discard all arguments
            # before an absolute path, so indexroot would get dropped
            # if the leading slash is not removed from src_path
            cleaned += [os.path.join(indexroot, str(src_path).lstrip(os.path.sep))]

    return cleaned

def split_path(path, indexroot):
    '''
    basenames that are not paths should be removed for matching in the query
    '''

    if os.path.isdir(path):
        return path, None

    # split the path up for matching
    parent, basename = os.path.split(path)

    # make sure parent is a directory
    if not os.path.isdir(parent):
        # allow caller to keep going instead of throwing an exception
        sys.stderr.write('Error: "{0}" is not a directory\n'.format(parent[len(indexroot) + 1:]))
        return None, None

    return parent, basename

def group_paths(paths, indexroot, severity='Warning'):
    '''
    group paths by dir/nondir so that all dirs can be passed into
    gufi_query at once and all nondirs can be passed into gufi_query
    one at a time
    '''

    dirs = []
    nondirs = []

    for path in clean_paths(paths, indexroot, severity):
        parent, basename = split_path(path, indexroot)

        # error
        if parent is None:
            continue

        if basename is None:
            dirs += [parent]
        else:
            nondirs += [[parent, basename]]

    return dirs, nondirs

def gen_cmds(config, args, paths, gen_cmd, severity='Warning'):
    '''
    generic command list generator

    split paths into directories and non-directories
        directories are a list of strings
        non-directories are a list of [parent, basename]

    then run gen_cmd on each non-directory one at a time and all directories at once

    returns a list of commands (list of strings):

    [
        ['gufi_query', ...],
        ['gufi_query', ...],
        ...
    ]
    '''

    dirs, nondirs = group_paths(paths, config.indexroot, severity)

    cmds = [gen_cmd(config, args, [path]) for path in nondirs]
    if len(dirs) != 0:
        # If the index parent is among the directory paths, give it its own
        # invocation with --min-level 1. This skips the level-0 SQL query on
        # ${SEARCH}/db.db, which would otherwise print the index root
        # summary row inserted by insert_index_parent_summary() (needed for
        # treesummary/treesummary_all on ${SEARCH}). Other directories are
        # grouped together so --min-level (a global gufi_query flag) is not
        # forced on unrelated paths.
        if config.indexroot in dirs:
            other_dirs = [d for d in dirs if d != config.indexroot]
            cmds.append(gen_cmd(config, args, [config.indexroot],
                                extra_query_flags=['--min-level', '1']))
            if other_dirs:
                cmds.append(gen_cmd(config, args, other_dirs))
        else:
            cmds.append(gen_cmd(config, args, dirs))

    return cmds

def default_run(cmd, stdout, stderr):
    return subprocess.Popen(cmd,           # pylint: disable=consider-using-with
                            stdout=stdout,
                            stderr=stderr,
                            text=True)

def single_run(args, cmd,
               stdout, stderr, run_func):
    # print it if requested
    if args.verbose:
        print_query(cmd)

    # run the command
    popen = run_func(cmd, stdout, stderr)

    # process results
    with popen:
        out, err = popen.communicate()     # block until query finishes

        rc = 0
        if popen.returncode != 0:
            rc = 1

    return rc, out, err

def run_cmds(args, cmds,
             err_rc, zero_processed_rc,
             stdout=None, stderr=None,
             run_func=default_run):
    # pylint: disable=too-many-arguments,too-many-positional-arguments

    rc = 0

    # make sure at least one path was processed
    processed_paths = 0

    stdout_results = ''
    stderr_results = ''

    if run_func is None:
        run_func = default_run

    # process commands one at a time
    for cmd in cmds:
        loop_rc, out, err = single_run(args, cmd,
                                       stdout, stderr, run_func)

        processed_paths += 1

        if loop_rc != 0:
            rc = err_rc

        if stdout is not None:
            stdout_results += out
        if stderr is not None:
            stderr_results += err

    if processed_paths == 0:
        return zero_processed_rc, '', ''

    return rc, stdout_results, stderr_results
