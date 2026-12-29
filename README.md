<p align="center">
  <img alt="labukDB" src="docs/images/labukdb-lockup-light.svg" width="420">
</p>

<h4 align="center">Read and write Delta Lake and Apache Iceberg tables from Java, without Spark. Embed it, or serve it over Arrow Flight.</h4>

<p align="center">
  <a href="https://github.com/codelabuk/labukDB/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/codelabuk/labukDB/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License" src="https://img.shields.io/badge/license-Apache%202.0-14B8A6"></a>
</p>

- **Delta Lake from scratch:** transaction log, pruning, Parquet to Arrow decode and the write path.
- **Iceberg:** reads and writes, using `iceberg-core` for Iceberg's metadata and manifests.
- **SQL (CLI and embedded):** joins, subqueries, window functions, `GROUPING SETS`, recursive queries.
- **Arrow Flight server:** reads and writes from Python or any other Flight client, using a JSON request (no SQL over Flight yet).
- **Table maintenance:** append, MERGE by key, compaction, vacuum.

## Quick start

Needs Java 17+ and Maven. A small Delta table is included in `examples/logs_delta`. Run from the repo root:

```bash
mvn clean package -DskipTests
bin/labukdb catalog add sample_logs examples/logs_delta
bin/labukdb query --sql "SELECT level, COUNT(amount) AS cnt FROM sample_logs GROUP BY level"
```

On Windows, use `bin\labukdb.bat` in place of `bin/labukdb`.

## Query it from Python

Start the server from the repo root:

```bash
java --add-opens=java.base/java.nio=org.apache.arrow.memory.core,ALL-UNNAMED -jar labukdb-server-app/target/labukdb-server-app.jar
```

Then, with `pip install pyarrow`:

```python
import json
import pyarrow.flight as flight

client = flight.FlightClient("grpc://localhost:9443")
query = {
    "tableRoot": "examples/logs_delta",
    "predicate": {"type": "cmp", "column": "level", "op": "EQ",
                  "literal": "ERROR", "literalType": "string"},
}
info = client.get_flight_info(
    flight.FlightDescriptor.for_command(json.dumps(query).encode("utf-8")))
for endpoint in info.endpoints:
    print(client.do_get(endpoint.ticket).read_all())
```


## How a read works

```mermaid
flowchart LR
    A[Transaction log / metadata] --> B[Snapshot]
    B --> C[Prune by partition and file stats]
    C --> D[Decode Parquet to Arrow]
    D --> E[Query operators]
    E --> F[CLI, Java API or Arrow Flight]
```

## Documentation

- [Usage](docs/USAGE.md): CLI flags, SQL subset, Flight request format, embedding, storage settings
- [Architecture](docs/ARCHITECTURE.md): how each layer works
- [Diagrams](docs/diagrams/)

---

*Copyright 2026 Afzal and labukDB contributors.
Licensed under the Apache License, Version 2.0 — see [LICENSE](LICENSE).*
