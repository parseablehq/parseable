# Staged files in schema conflict

A staged Arrow file can declare, for a field, a type that the stream's schema does not have, or two staged files of one event minute can give a new field incompatible types. Such a file cannot be part of a Parquet file the stream's schema describes. Conversion does not repair it and does not publish it: it moves the file, unchanged, to a quarantine directory and converts the rest of the minute.

## What is quarantined

The decision is made per file, when its conversion group is converted:

- A file with a field whose type does not agree with the stream's field of that name. For a field the stream does not have yet, the type conversion has already staged for upload counts.
- Where neither has the field and the staged files of the minute disagree about it: every file that carries the field. Files without it are not involved.
- A file whose batches cannot be read under the schema the rest of the group merges to, such as a struct column with other children.

Differences Arrow's schema merge absorbs are not conflicts: nullability, a null-typed column, nullability inside a list or struct, extra struct children against the stream's schema.

Nothing is written on account of a quarantined file: no Parquet file, no staged schema, no change to the stream's schema. It is not retried. Rows the file held in staging memory are released, so they are no longer returned by queries.

## Where the files go

`<staging directory>/[<tenant>/]<stream>/quarantine/<group>/`

`<group>` is the name of the Parquet file the group would have become, without its extension, so it carries the event minute: `date=YYYY-MM-DD.hour=HH.minute=MM.[<custom partitions>.]<host>.data.<ulid>`. Each directory holds the sealed staging files as they were, named `<schema key>.date=….data.arrows`, and a `CONFLICT.txt` naming the stream and, per file, the field, the two types and the staging path it came from.

The files are ordinary Arrow IPC stream files and can be read with any Arrow library, for example `pyarrow.ipc.open_stream(path).read_all()`.

The server never reads this directory. Conversion lists `*.arrows` in the staging root and in `processing_*` directories; upload lists `*.parquet` and `.schema` files in the staging root; start-up recovery looks at root `*.part` files, journals and `processing_*`.

There is no size limit and no automatic clean-up. Deleting the stream removes its staging directory, quarantine included.

## How to notice

- An error log line per conversion group that had conflicting files: `Schema conflict in staged data of stream <stream>: quarantined N Arrow files (R rows) in <directory>; …` followed by each file and its conflict.
- `parseable_staging_quarantine_files{stream,tenant_id}` and `parseable_staging_quarantine_bytes{stream,tenant_id}`: what the directory holds now. They are set from the directory at start-up and after every move.
- `parseable_staging_quarantined_files` and `parseable_staging_quarantined_rows` (same labels): moves made since the process started.

## What to do with the files

To recover the rows, read the files, cast or rename the conflicting column to what the stream's schema has, and send the rows through the ingest API. Moving a file back into the staging root only gets it quarantined again unless the stream's schema has changed to match it.

To discard them, delete the group directory. The gauges follow at the next start-up or the next quarantine of that stream.

## Custom header fields

An `X-P-<name>` request header adds the field `<name>` to every record of the request, as text, unless the body already has a field of that name. This was the usual source of a staged column that contradicts the stream: a header named like a field the stream already has with another type (`X-P-Level: debug` on a stream whose `level` is numeric).

When the stream already has a field of the header's name with a type text does not merge into:

- if the header's value can be represented in that type (`X-P-Level: 30` for a numeric `level`, `true` for a boolean, a timestamp for a timestamp), it is stored in that type;
- otherwise the header field is not applied to the request's records, and `parseable_ingest_header_fields_not_applied` is incremented.

The body's data is kept and the request is accepted in both cases. Nothing is renamed. The same applies to the generated `p_` fields.
