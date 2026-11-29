# Paimon Flight SQL probe

The probe creates a small Paimon warehouse on a shared local volume, starts the Arrow Flight server with `TABLE_FORMAT=paimon`, and verifies queries through Flight SQL.

Run from the repository root with Docker and Docker Compose v2. The image build downloads dependencies. DuckDB may download the `paimon` extension on first run.

```bash
bash docker/paimon-probe/run.sh
```

The probe checks these queries against `demo.orders`:

| Query | Expected |
| --- | --- |
| `SELECT id FROM demo.orders ORDER BY id` | `1, 2, 3` |
| `SELECT COUNT(*) AS c FROM demo.orders` | `3` |
| `SELECT SUM(price) AS s FROM demo.orders` | `600` |

To compare another locally built server image, set `FLIGHT_RUNTIME_IMAGE` before running the probe.

Remove disposable containers and volume when done:

```bash
docker compose -f docker/paimon-probe/compose.yml down --volumes
```
