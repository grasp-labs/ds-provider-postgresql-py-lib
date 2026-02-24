# ds-provider-postgresql-py-lib

A PostgreSQL provider for the DS resource plugin ecosystem.

## Installation

```bash
pip install ds-provider-postgresql-py-lib
```

## Features

- PostgreSQL linked service with connection pooling and health checks.
- PostgreSQL dataset implementation with support for:
  - `read()`
  - `create()`
  - `update()`
  - `upsert()`
  - `delete()`
  - `purge()`
- DS resource typing via:
  - `ds.resource.linked_service.postgresql`
  - `ds.resource.dataset.postgresql`

## Usage

### Public exports

```python
from ds_provider_postgresql_py_lib import (
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
    __version__,
)
```

### Minimal linked service example

```python
import os
import uuid

from ds_provider_postgresql_py_lib import (
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)

linked_service = PostgreSQLLinkedService(
    id=uuid.uuid4(),
    name="postgres-linked-service",
    version="1.0.0",
    settings=PostgreSQLLinkedServiceSettings(
        uri=os.getenv("DATABASE_URI", ""),
    ),
)

linked_service.connect()
ok, message = linked_service.test_connection()
print(ok, message)
```

### Minimal dataset read example

```python
import os
import uuid

from ds_provider_postgresql_py_lib import (
    PostgreSQLDataset,
    PostgreSQLDatasetSettings,
    PostgreSQLLinkedService,
    PostgreSQLLinkedServiceSettings,
)
from ds_provider_postgresql_py_lib.dataset.postgresql import ReadSettings

dataset = PostgreSQLDataset(
    id=uuid.uuid4(),
    name="postgres-dataset",
    version="1.0.0",
    linked_service=PostgreSQLLinkedService(
        id=uuid.uuid4(),
        name="postgres-linked-service",
        version="1.0.0",
        settings=PostgreSQLLinkedServiceSettings(
            uri=os.getenv("DATABASE_URI", ""),
        ),
    ),
    settings=PostgreSQLDatasetSettings(
        schema="public",
        table="test",
        read=ReadSettings(limit=10),
    ),
)

dataset.linked_service.connect()
dataset.read()
print(dataset.output)
```

## Requirements

- Python 3.11+
- See `pyproject.toml` for the full dependency set.

## Documentation

- Repository: <https://github.com/grasp-labs/ds-provider-postgresql-py-lib>
- Docs: <https://grasp-labs.github.io/ds-provider-postgresql-py-lib/>

## Development

```bash
git clone https://github.com/grasp-labs/ds-provider-postgresql-py-lib.git
cd ds-provider-postgresql-py-lib
uv sync --all-extras --dev
make test
```

## License

Apache-2.0. See `LICENSE-APACHE`.

## Support

- Issues: <https://github.com/grasp-labs/ds-provider-postgresql-py-lib/issues>
- Releases: <https://github.com/grasp-labs/ds-provider-postgresql-py-lib/releases>
