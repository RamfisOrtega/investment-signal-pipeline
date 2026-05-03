# Investment Signal Pipeline

A Declarative Automation Bundle (DAB) deployed on Databricks Free Edition.

Built as a portfolio project aligned with AI/Data Engineering roles in financial services.

## What it does
Ingests financial market signals and unstructured research documents, cleans and scores
each equity bar, ranks research documents per ticker using TF-IDF retrieval, and writes
scored output to a Delta table in Unity Catalog.

## Pipeline tasks

- **ingest** — loads financial signals JSON from Unity Catalog Volume into a Delta table
- **clean_score** — cleans raw signals, computes bar return and spread, imputes missing sentiment
- **rag_output** — ranks research documents per ticker using TF-IDF, writes scored_signals table

## Output
Delta table `workspace.default.scored_signals` with columns:
- `ticker` — equity symbol
- `bar_return` — last bar price return
- `sentiment_score` — news sentiment (imputed if missing)
- `supporting_doc_1` — top ranked research document for this ticker
- `supporting_doc_2` — second ranked research document

## Stack
- Databricks Free Edition — serverless compute
- Declarative Automation Bundle — infrastructure as code
- Unity Catalog Volumes — data storage
- Delta Lake — output tables
- Python — no external ML frameworks

## Deploy and run
```bash
databricks bundle deploy --target dev
databricks bundle run signal_pipeline --target dev
```
