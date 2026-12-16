# ArcGIS Hub Datasets Scraper A2A Agent

An [Agent-to-Agent (A2A) protocol v1.0](https://a2a-protocol.org/latest/) Agent Card and JSON-RPC 2.0 server for the public [ArcGIS Hub Datasets Scraper - Open GIS Data Apify Actor](https://apify.com/benthepythondev/arcgis-hub-datasets-scraper).

ArcGIS Hub Datasets Scraper A2A answers one question for GIS analysts, civic data teams and open-data catalog builders: which ArcGIS Hub datasets match a search query, and what are their owners, organizations, dates, tags, types, access levels, licenses and links? Agents discover the card at `/.well-known/agent-card.json`, read the two skills, and send a `query` and `maxResults` count to `POST /a2a`. The server runs the Apify Actor, then returns normalized dataset rows or a deterministic summary computed from those rows.

Everything uses the Python standard library (Python 3.9 or newer). There are no third-party dependencies.

## What is in this repository

| File | Purpose |
| --- | --- |
| `server.py` | A2A v1.0 HTTP server: `GET /.well-known/agent-card.json`, `GET /.well-known/agents.json`, `POST /a2a` (JSON-RPC 2.0), `GET /health`. |
| `agent-card.json` | Committed A2A v1.0 Agent Card for the ArcGIS Hub Datasets Scraper agent. |
| `agents.json` | `agents.json` catalog entry (array format) with the agent's two capabilities and JSON Schemas. |
| `data/arcgis-hub-datasets-scraper-actor.json` | Snapshot of the live Apify Store metadata used to build the card. |
| `scripts/generate_card.py` | Regenerates the card, catalog and snapshot from the public Apify Store API (`--write`, `--check`). |
| `tests/test_server.py` | Offline test suite: card schema, JSON-RPC methods, task lifecycle, cancellation, auth, catalog summary calculations and a local mock of the Apify API. |
| `Dockerfile` | Container entry point for the server. |

## Quick start

```bash
git clone https://github.com/benthepythondev00/apify-arcgis-hub-datasets-scraper-a2a.git
cd apify-arcgis-hub-datasets-scraper-a2a
python3 -m unittest discover -s tests -v

export APIFY_TOKEN=<your Apify API token>
export A2A_PUBLIC_URL=https://your-agent-host.example
python3 server.py --host 127.0.0.1 --port 8787
```

`GET /health` returns `{"status": "healthy"}`. The Agent Card is served at `http://127.0.0.1:8787/.well-known/agent-card.json`.

Environment variables:

| Variable | Required | Purpose |
| --- | --- | --- |
| `APIFY_TOKEN` | yes for requests | Apify API token used to run `benthepythondev/arcgis-hub-datasets-scraper`. |
| `A2A_PUBLIC_URL` | recommended | Public HTTPS origin baked into the served card and catalog URLs. |
| `A2A_BEARER_TOKEN` | when exposed publicly | When set, `POST /a2a` requires `Authorization: Bearer <token>` and the served card declares the bearer scheme. |
| `APIFY_BASE_URL` | no | Override the Apify API base (default `https://api.apify.com`). |
| `A2A_ACTOR_ID` | no | Override the Actor id (default `benthepythondev~arcgis-hub-datasets-scraper`). |
| `A2A_RUN_TIMEOUT` | no | Seconds to wait for one Actor run (default `240`). |

The committed `agent-card.json` and `agents.json` use the RFC 2606 reserved host `https://apify-arcgis-hub-datasets-scraper-a2a.example.com` as the deployment placeholder. The server replaces that origin at request time with `A2A_PUBLIC_URL` (or the request `Host` header), so the card served at `/.well-known/agent-card.json` always advertises the real endpoint. If you deploy the server at `https://agent.example.org`, set `A2A_PUBLIC_URL=https://agent.example.org` and the served interface URL becomes `https://agent.example.org/a2a`.

## Agent Card

The card at `GET /.well-known/agent-card.json` follows the A2A v1.0 AgentCard shape:

- `supportedInterfaces`: one JSON-RPC interface (`protocolBinding: "JSONRPC"`, `protocolVersion: "1.0"`) at `/a2a`.
- `provider`: `benthepythondev`, `https://apify.com/benthepythondev`.
- `documentationUrl`: the live product page on apify.com.
- `capabilities`: `streaming`, `pushNotifications` and `extendedAgentCard` are `false`.
- `skills`: `arcgis.catalog` and `arcgis.catalog_summary`.
- Caching headers: `Cache-Control: public, max-age=3600` and an `ETag` (conditional `If-None-Match` returns 304).

The same server serves `GET /.well-known/agents.json`, an array-based multi-agent catalog entry with each capability's `input_schema` and `output_schema` (see the [agents.json spec](https://www.a2a-registry.org/resources/agents-json-spec)).

## Skills

Both skills map directly to the Apify Actor input:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `query` | string | no | ArcGIS Hub open-data search expression sent as the `q` parameter, 1 to 300 characters after whitespace collapse. Default `"climate"`. |
| `maxResults` | integer | no | 1 to 1000 saved rows. Default 3, matching the Actor default. |

The Actor queries `https://hub.arcgis.com/api/search/v1/collections/dataset/items` with `q={query}` and `limit={maxResults}`, follows next links to collect more pages up to `maxResults`, deduplicates repeated dataset ids and pushes one normalized row per dataset. Rows carry `dataset_id`, `name`, `description`, `owner`, `source_org`, `created_at`, `modified_at`, `tags`, `item_type`, `access`, `license`, `dataset_url`, `source` (`ArcGIS Hub`) and `scraped_at`; fields the Hub does not return for a record are `null`. `created_at` and `modified_at` are the epoch-millisecond values returned by the Hub API. When the Hub returns no matching records the Actor finishes with an empty dataset, and the A2A task still completes with `count: 0` and a plain-text note.

### `arcgis.catalog`

Returns normalized ArcGIS Hub dataset rows for the query, one row per dataset. Each row carries the dataset id, name and description, owner and source organization, created and modified timestamps, tag list, item type, access level, license, dataset URL, source name and scrape timestamp.

Output artifact: JSON with `skill`, `input`, `count`, `items` and the `runId`, `datasetId` and `source` (the apify.com product URL), plus a plain-text summary part.

### `arcgis.catalog_summary`

Runs the same request and computes findings from the returned rows only:

- `result_count`
- `organizations`: row counts and share by `source_org` (missing values counted as `unknown`)
- `owners`: row counts and share by `owner` (missing values counted as `unknown`)
- `item_types`: row counts and share by lowercased `item_type`
- `access_values`: row counts and share by lowercased `access`
- `licenses`: row counts and share by lowercased `license`
- `top_tags`: the 20 most frequent lowercased tags with the number of rows containing each tag and its share of rows
- `created` and `modified`: count of parseable values plus the `earliest` and `latest` raw values, accepting epoch milliseconds and ISO timestamps
- `missing_fields`: core output fields with at least one null or empty value
- `first_result`: digest of the first returned row

No figure is estimated or invented.

## JSON-RPC endpoint

Send JSON-RPC 2.0 requests to `POST /a2a` with the A2A `A2A-Version: 1.0` header. Methods implemented: `SendMessage`, `GetTask`, `ListTasks`, `CancelTask`. Unsupported capabilities return the A2A error codes: `-32004` for streaming and extended card requests, `-32003` for push notification configuration, `-32001` for unknown tasks, `-32002` for canceling a finished task, `-32009` for an unsupported `A2A-Version`.

Search example:

```bash
curl -s -X POST http://127.0.0.1:8787/a2a \
  -H 'Content-Type: application/json' \
  -H 'A2A-Version: 1.0' \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "SendMessage",
    "params": {
      "message": {
        "messageId": "msg-1",
        "role": "ROLE_USER",
        "parts": [
          {"data": {"query": "climate", "maxResults": 5}}
        ]
      }
    }
  }'
```

The response is `{"result": {"task": {...}}}` with `status.state` set to `TASK_STATE_COMPLETED` and the rows in `artifacts[0].parts[0].data`. A plain-text part also works: `"Search ArcGIS Hub datasets for climate"` maps to `query="climate"` and `"Show the top 10 GIS datasets about air quality"` maps to `query="air quality", maxResults=10`. Add `configuration.returnImmediately: true` to return the task before the Actor finishes, then poll `GetTask` or call `CancelTask`.

Summary example: include `"skill": "arcgis.catalog_summary"` in the data part, or write a request such as `"Summarize ArcGIS Hub datasets for climate"` or `"What is the license breakdown for open GIS datasets about flooding?"`.

A task is kept in process memory (last 500 tasks) and is not persisted across restarts. Use `historyLength` and `includeArtifacts` on `GetTask` and `ListTasks` to control response size.

## Deploying

Run behind an HTTPS reverse proxy and set `A2A_PUBLIC_URL` to the public origin. Set `A2A_BEARER_TOKEN` whenever the endpoint is reachable from the public internet, because every successful request runs the paid Apify Actor on the server's Apify account.

```bash
docker build -t arcgis-hub-datasets-a2a .
docker run --rm -p 8787:8787 \
  -e APIFY_TOKEN=<your Apify token> \
  -e A2A_PUBLIC_URL=https://your-agent-host.example \
  -e A2A_BEARER_TOKEN=<random token> \
  arcgis-hub-datasets-a2a
```

## Registry discovery

- Agent Card: `https://<your-host>/.well-known/agent-card.json`
- Multi-agent catalog: `https://<your-host>/.well-known/agents.json`
- Public A2A registries can index the card URL once the server is reachable; the A2A protocol discovery guide lists well-known URI and registry mechanisms: https://a2a-protocol.org/latest/topics/agent-discovery/

## Keeping the card current

```bash
python3 scripts/generate_card.py --check   # compares live Apify Store metadata with the committed files
python3 scripts/generate_card.py --write   # refreshes data/arcgis-hub-datasets-scraper-actor.json, agent-card.json and agents.json
```

The generator reads the public Apify Store API and needs no key. `--check` exits non-zero if the Actor title, description, version, icon, categories, pricing model or example input drifts from the committed snapshot.

## Pricing and terms

The ArcGIS Hub Datasets Scraper Actor is pay-per-event on Apify; the live prices, plan discounts, limits and terms are on the product page: https://apify.com/benthepythondev/arcgis-hub-datasets-scraper

Dataset metadata come from the public ArcGIS Hub search API at https://hub.arcgis.com/api/search/v1/collections/dataset/items. Verify consequential GIS, licensing or operational decisions against the authoritative dataset owner and the ArcGIS Hub item page.

This project is an independent A2A wrapper around the public Apify Actor. It is not endorsed by Apify or Esri. The Actor page on apify.com is the authoritative source for pricing and terms.

## License

MIT. See `LICENSE`.
