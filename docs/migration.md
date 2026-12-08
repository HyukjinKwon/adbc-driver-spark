<!-- SPDX-License-Identifier: Apache-2.0 -->
# Migrating to adbc-drivers/spark

This driver's Spark Connect client, `sc://` connection strings and parameter
binding are now part of [adbc-drivers/spark](https://github.com/adbc-drivers/spark),
which also supports Spark's Thrift and Livy APIs. Development continues there.
These notes are for adbc-drivers/spark `X.Y.Z` or later.

## Installing

Install the driver with [dbc](https://columnar.tech/dbc), and for Python, the
ADBC driver manager:

```sh
dbc install spark
pip install adbc-driver-manager
```

There is no Python package for the upstream driver. Load it through
`adbc_driver_manager` instead:

=== "Old"

    ```python
    import adbc_driver_spark.dbapi as dbapi

    conn = dbapi.connect("sc://localhost:15002")
    ```

=== "Upstream"

    ```python
    from adbc_driver_manager import dbapi

    conn = dbapi.connect(
        driver="spark",
        db_kwargs={"uri": "sc://localhost:15002/;use_ssl=false"},
    )
    ```

The `token=` and `use_ssl=` arguments of the old `connect` become `/;token=...`
and `/;use_ssl=...` in the connection string, or the options below.

Go programs can import `github.com/adbc-drivers/spark/go` and create the driver
with `spark.NewDriver`.

## TLS

Upstream uses TLS for Spark Connect unless told otherwise, `sc://` connection
strings included. The old driver used plaintext unless the connection string or
an option asked for TLS, or a token was passed with `token=`. For a server
without TLS, such as a local one, add `/;use_ssl=false` to the connection string
or set `spark.tls` to `false`.

## Connection strings

| Old | Upstream |
|-----|----------|
| `sc://host:port`, `sc://host` | The same. The port defaults to 15002. |
| `sc://host:port/;key=value;...` | The same for `token`, `use_ssl`, `user_id`, `user_agent` and `session_id`. Other keys are sent as gRPC headers. |
| `host:port`, `grpc://host:port` | `sc://host:port/;use_ssl=false` |
| `grpcs://host:port`, `sc+tls://host:port` | `sc://host:port` |

The old driver also accepted `userid` and `user` for `user_id`, `useragent` for
`user_agent`, `sessionid` for `session_id`, and `usessl`, `use_tls`, `usetls`
and `ssl` for `use_ssl`. Use the standard names: upstream sends any other key
as a header, so `usessl=true` would not turn TLS on.

## Options

| Old | Upstream |
|-----|----------|
| `uri`, `adbc.spark.uri` | `uri` |
| `adbc.spark.token` | `password`. With an `sc://` connection string, a password selects token authentication. |
| `adbc.spark.tls.enabled` | `spark.tls` |
| `adbc.spark.user_id` | `username` |
| `adbc.spark.user_agent` | `spark.connect.user_agent`, which is appended to the driver's own user agent |
| `adbc.spark.session_id` | `spark.connect.session_id` |
| `adbc.spark.headers.<name>` | `spark.connect.call_header.<name>`. Binary (`-bin`) headers are not supported. |

Without a user ID, upstream sends the `USER` environment variable, or `na`,
where the old driver sent none. See the upstream
[option reference](https://github.com/adbc-drivers/spark/blob/main/go/docs/spark.md)
for the rest.

## Other differences

- **Table types.** `GetObjects` reports a table's type from Spark's
  `SHOW TABLE EXTENDED`, such as `MANAGED`, `EXTERNAL` or `VIEW`, and `TABLE`
  when Spark gives none. Temporary views are `VIEW`. The old driver reported
  `TABLE` and `TEMPORARY`, so update table type filters.
- **Errors.** The gRPC status code is in the `spark.connect.grpc_status` error
  detail rather than in the vendor code.
- **Platforms.** Upstream publishes builds for Linux (x86-64 and arm64), macOS
  (arm64) and Windows (x86-64 and arm64). There is no macOS x86-64 build.
- **Spark versions.** Upstream tests Spark Connect 4.0 to 4.3. The old driver
  also tested Spark Connect 3.5.
