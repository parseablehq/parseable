# Staged files in schema conflict

A staged Arrow file can declare, for a field, a type that the stream's schema does not have, or two staged files of one event minute can give a new field incompatible types. Such a file cannot be part of a Parquet file the stream's schema describes. Conversion does not repair it and does not publish it: it moves the file, unchanged, to a quarantine directory and converts the rest of the minute.

## What is quarantined

The decision is made per file, when its conversion group is converted:

- A file with a field whose type does not agree with the stream's field of that name. For a field the stream does not have yet, the type conversion has already staged for upload counts: the `.schema` file in the stream's staging directory, and what conversion staged last if the uploader has taken that file since.
- Where neither has the field and the staged files of the minute disagree about it: every file that carries the field. Files without it are not involved.
- A file whose batches cannot be read under the schema the rest of the group merges to, such as a struct column with other children.

Differences Arrow's schema merge absorbs are not conflicts: nullability, a null-typed column, nullability inside a list or struct, extra struct children against the stream's schema.

Nothing is written on account of a quarantined file: no Parquet file, no staged schema, no change to the stream's schema. It is not retried. Rows the file held in staging memory are released, so they are no longer returned by queries.

## Where the files go

`<staging directory>/[<tenant>/]<stream>/quarantine/<group>/`

`<group>` is the name of the Parquet file the group would have become, without its extension, so it carries the event minute: `date=YYYY-MM-DD.hour=HH.minute=MM.[<custom partitions>.]<host>.data.<ulid>`. Each directory holds the sealed staging files as they were, named `<schema key>.date=….data.arrows`, and a `CONFLICT.txt` naming the stream and, per file, the field, the two types and the staging path it came from.

The files are ordinary Arrow IPC stream files and can be read with any Arrow library, for example `pyarrow.ipc.open_stream(path).read_all()`.

The server never reads this directory. Conversion lists `*.arrows` in the staging root and in `processing_*` directories; upload lists `*.parquet` and `.schema` files in the staging root; start-up recovery looks at root `*.part` files, journals and `processing_*`.

There is no size limit and no automatic clean-up. Deleting the stream removes its staging directory, quarantine included, and the stream's series of the metrics below.

## How to notice

- An error log line per conversion group that had conflicting files: `Schema conflict in staged data of stream <stream>: quarantined N Arrow files (R rows) in <directory>; …` followed by each file and its conflict.
- `parseable_staging_quarantine_files{stream,tenant_id}` and `parseable_staging_quarantine_bytes{stream,tenant_id}`: what the directory holds now. They are set from the directory at start-up and after every move.
- `parseable_staging_quarantined_files` and `parseable_staging_quarantined_rows` (same labels): moves made since the process started.

## After a restart

A field that conversion staged for upload and that was not uploaded before the process stopped is part of the stream's schema again at start-up: the staged `.schema` file is read with the stored schema, and for a field both have the stored type is kept. Staged files left by the stopped process are judged against that schema, so a file that agrees with what was staged is converted and one that contradicts it is quarantined, whichever is found first. An event that then gives such a field another type is handled by ingest like any other type conflict.

If a staged `.schema` file cannot be read, or the `.schema` files in the directory do not merge with each other, start-up goes on without them and logs a warning: `Stream <stream>: the schema staged in <directory> before the restart is not added to the stream's schema at start-up: <reason>. …`. A field that was staged and not uploaded then takes the type of the first event that carries it.

## When the staged schema itself is the problem

One case is not quarantined. If the schema of a conversion group cannot be added to the schema staged for upload, and no file of the group contradicts the stream's schema, the fault is not in the group: the staged `.schema` gives a field another type than the stream has, or the `.schema` files in the directory do not merge with each other. Setting the group aside would set aside everything the stream converts from then on, so the group is published, as before this change.

This server does not get a single node into that state with data it staged itself. It can be reached when another ingestor's type for a field was stored first and this node restarts with its own type still staged, or when a `.schema` file was left in that state by other means.

Every time it happens:

- an error log line: `Schema staged for upload contradicts stream <stream>: field <field>: the schema staged for upload has <type>, the stream and the files being converted have <type>. Publishing <file> …`;
- `parseable_staging_staged_schema_conflicts{stream,tenant_id}` is incremented, once per conversion group;
- the conversion cycle reports the error, and the staged schema cannot be uploaded until the `.schema` file is corrected or removed.

Treat a non-zero value as something to resolve: until then the stream's staged schema is not uploaded, and Parquet files of both types may exist for the field.

## What to do with the files

To recover the rows, read the files, cast or rename the conflicting column to what the stream's schema has, and send the rows through the ingest API. Moving a file back into the staging root only gets it quarantined again unless the stream's schema has changed to match it.

To discard them, delete the group directory. The gauges follow at the next start-up or the next quarantine of that stream.

## Custom header fields

An `X-P-<name>` request header adds the field `<name>` to every record of the request, as text, unless the body already has a field of that name. This was the usual source of a staged column that contradicts the stream: a header named like a field the stream already has with another type (`X-P-Level: debug` on a stream whose `level` is numeric).

When the stream already has a field of the header's name with a type text does not merge into:

- if the header's value can be represented in that type (`X-P-Level: 30` for a numeric `level`, `true` for a boolean, a timestamp for a timestamp), it is stored in that type;
- otherwise the header field is not applied to the request's records, and `parseable_ingest_header_fields_not_applied{stream,tenant_id}` is incremented, once per field and per batch of records built from the request.

The body's data is kept and the request is accepted in both cases. Nothing is renamed. The same applies to the generated `p_` fields.

The type is chosen from the stream's schema as the request found it. A request that adds a field while another request is giving the same new field another type can still stage a file that is quarantined later; the window is the handling of one request.

## Upgrading

A version without this change stored every header field as text, also on a stream whose field of that name has another type, and published such files as they were. Files that version staged and did not convert are judged by the rules above after the upgrade: a file with a text header column on a typed field is quarantined, whether or not its values would have fitted the field.

An orderly shutdown converts everything in staging, so this only concerns a node that is upgraded after the old version crashed or was killed, or that had conversion failing. It happens once, in the first conversion cycles after the upgrade, and only for streams that received such headers.

What you see:

- the error log line under "How to notice", with `field <name>: the stream's schema has <type>, this file has Utf8` for each file;
- `parseable_staging_quarantined_files{stream,tenant_id}` and `parseable_staging_quarantined_rows` rising right after the upgrade and not afterwards; `parseable_staging_quarantine_files` and `parseable_staging_quarantine_bytes` showing what is held;
- the rows of those files missing from query results.

To recover the rows, read each file under `quarantine/<group>/`, cast the header column to the stream's type where the values fit (or drop it, or rename it), and send the rows through the ingest API. They are stored with the time of re-ingestion unless the stream has a time partition field of its own. Then delete the group directory.

To avoid it, stop the old version in an orderly way before upgrading and check that the stream's staging directory holds no `*.arrows` or `*.part` files and no `processing_*` directories.
