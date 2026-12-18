# Real Spread Tree Example
This directory contains files used to convert a real external data set
into a spread tree and then copy that data into external database
files. Do not use these files directly, since the actual external data
is not provided. Instead, use these as templates for the external data
you will add to your indexes.

## Files:
- **run.sh**
    - End-to-end set up, conversion, and querying of external databases.
    - Start here.

- **setup.sh**
    - Sets up `extdbprefix.d` and `fsid.db`.

- **extdb_schema.sql.in**
    - Schema for the shard and external database files.
    - This is an `.in` template file because `@SQLITE_VEC@` is replaced during `setup.sh`.

- **copy_to_shard.sh**
    - Script to copy source data to shards in the shard tree.

- **shard_to_extdb.sql.in**
    - SQL to do data copying from shard to external database files.
    - This is an `.in` template file because `@SQLITE_VEC@` is replaced during `setup.sh`.
