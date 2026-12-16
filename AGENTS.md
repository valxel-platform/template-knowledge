# Working on this repo

Built from the Valxel template for a knowledge index served as MCP tools. README.md explains the design; this file
is what to know before changing it.

## Commands

```bash
uv sync
uv run pytest                        # KNOWLEDGE_TEST_DATABASE_URL=... also runs the Postgres store
uv run python -m evals.run           # the golden set, offline: the `retrieval` check
uv run ruff check . && uv run ruff format --check . && uv run mypy
```

Run all of them before you call a change done.

## Where a change goes

| To change | Edit |
| --- | --- |
| What agents may search, where it comes from, who may see it | `knowledge.yaml`, read by `config.py` |
| Records in, passages out | `ingest.py`, `passages.py` |
| Search and ranking | `retriever.py`; embeddings and reranking in `models.py` (through the LLM gateway) |
| The MCP tools | `server.py`; who may call them in `security.py` |
| Index versions | `store.py`, `pgstore.py`, `admin.py` |
| The golden set | `evals/` |

## Conventions

- New behavior goes behind the feature's flag: `flags.enabled("<key>", user=...)`.
- Record what the feature's goal counts with `events.record("<event>")` (from `valxel`): categories only, never a person.
- Audit records (`valxel.audit`) carry ids only; never field values.
- No PHI, tokens or message content in logs, spans, events or error reports.
- Every passage carries who may see it; search never returns a passage the caller can't.
- Embeddings and reranking only through the product's LLM gateway.
- A change to retrieval keeps the golden set passing; add cases for what you change.

## Don't edit

- `src/knowledge/flags.py` and `src/knowledge/errors.py`: the platform keeps them exact. Change them in valxel-platform/agentic-sdlc.
- The `valxel` library (audit, events, cohorts, telemetry): a dependency, pinned to one version per
  product in `pyproject.toml`. Change it in valxel-platform/valxel-py.
- `.github/workflows/security.yml`, `.github/scripts/`, `contracts/audit/`, `contracts/events/`:
  managed by the platform.
