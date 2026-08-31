# ADR-005: Bronze is Iceberg-native, not queried directly by DuckDB

## Context

The obviously nicer architecture: write bronze with pyiceberg, then let DuckDB's own `iceberg_scan()` extension query those tables directly with SQL, the same engine used for the analytics layer, one less API to juggle. This was the first thing tried, before any of the rest of this project was built.

## Decision

It does not work on Windows, confirmed by three separate direct spikes, not a one-off fluke or a config mistake:

1. pyiceberg's `PyArrowFileIO` writes internal manifest and metadata references using a `file://C:\Users\...`-style URI (backslashes, inherited from `Path.__str__()` on Windows). DuckDB's `iceberg_scan()` can open the top-level metadata JSON this way, but chokes on that same URI form when it dereferences the manifest-list Avro files it points to: `IO Error: Cannot open file "file://C:\...": The filename, directory name, or volume label syntax is incorrect.`
2. Rewriting the warehouse location to a POSIX-correct `file:///C:/...` URI (via `Path.as_uri()`) fixes DuckDB's read, but breaks pyiceberg's own write path instead: its PyArrow-based local filesystem handler rejects the resulting leading-slash-before-drive-letter form (`/C:/...`) with `OSError: [WinError 123]`.
3. Passing DuckDB the raw Windows path with no `file://` prefix at all gets one step further (the initial metadata read succeeds) but fails at the same manifest-dereference point, because the paths pyiceberg already wrote into that metadata are still in the backslash form from case 1.

Given a real choice between two libraries that disagree about Windows path syntax, this project routes around the conflict rather than patching either library: **bronze stays Iceberg-native, read and written exclusively through pyiceberg's own Python API** (`table.append()`, `table.scan().to_pandas()`). DuckDB is used only for the analytics layer (dims, facts, marts), fed by pandas DataFrames that came out of pyiceberg, registered via `con.register()`, the same bridge pattern the sibling Porto and terrapath-migration projects already use between pandas and DuckDB.

## Consequences

This project cannot show a single SQL query spanning bronze and the analytics layer, every bronze read goes through Python first. On a real AWS deployment (Glue Catalog, S3, Athena or Redshift Spectrum) this specific incompatibility would not exist, it is a Windows-local-filesystem quirk in two libraries' path handling, not a property of Iceberg itself, so the architecture described in ADR-001's upgrade path is not weakened by this finding. It is recorded here because silently avoiding the direct-query path without explaining why would look like an oversight rather than a decision.
