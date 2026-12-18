# Changelog

## 0.2.1 (2026-12-18)

- fix: publish ESS to prod ([#978](https://github.com/datagouv/datagouv-dags/pull/978))


## 0.2.0 (2026-12-18)

- feat: add ESS consolidation DAG ([#823](https://github.com/datagouv/datagouv-dags/pull/823))
- fix(grist): pace and retry requests to avoid Incapsula WAF blocks ([#968](https://github.com/datagouv/datagouv-dags/pull/968))
- refactor: reduce coupling in utils ([#967](https://github.com/datagouv/datagouv-dags/pull/967))


## 0.1.0 (2026-12-14)

- feat(hvd): pick the most relevant dataservice ([#944](https://github.com/datagouv/datagouv-dags/pull/944))
- fix(deps): ensure we install Airflow 3.2.1 official constraints ([#962](https://github.com/datagouv/datagouv-dags/pull/962))
- fix: don't depend on airflow env vars to read relative files ([#946](https://github.com/datagouv/datagouv-dags/pull/946))
- fix: exclude archived datasets from schemas consolidation ([#959](https://github.com/datagouv/datagouv-dags/pull/959))
- fix: ignore (and add warning log) for unexpected manifests ([#942](https://github.com/datagouv/datagouv-dags/pull/942))
- fix: improve Tchap notification for remote schemas ([#952](https://github.com/datagouv/datagouv-dags/pull/952))
- fix: make datagouv_dags importable in prod Airflow 3 ([#945](https://github.com/datagouv/datagouv-dags/pull/945))
- fix(meteo): accept underscores in INFOS_POSTES commune names ([#960](https://github.com/datagouv/datagouv-dags/pull/960))
- fix: retry idempotent task 'commit_changes' on error ([#958](https://github.com/datagouv/datagouv-dags/pull/958))
- fix: retry on dgv_bizdev / process_potential_spam errors ([#935](https://github.com/datagouv/datagouv-dags/pull/935))
- fix(s3): revert wrong type fix in [#895](https://github.com/datagouv/datagouv-dags/pull/895)
- fix: set timeout for PNT dags ([#955](https://github.com/datagouv/datagouv-dags/pull/955))
- fix: use the new field to detect dataset published with schema ([#908](https://github.com/datagouv/datagouv-dags/pull/908))
- refacfor: delete dead code (old DAG used for a migration from api.gouv.fr) ([#949](https://github.com/datagouv/datagouv-dags/pull/949))
- refactor: handle the repo renaming in the code ([#936](https://github.com/datagouv/datagouv-dags/pull/936))
- refactor: move code to subdirectory with package name ([#938](https://github.com/datagouv/datagouv-dags/pull/938))
- refactor: remove unused DAG (data_processing_postgres_meteo), paused in prod ([#950](https://github.com/datagouv/datagouv-dags/pull/950))
- test: avoid stubbing airflow ([#966](https://github.com/datagouv/datagouv-dags/pull/966))
- test: move test under datagouv_dags ([#948](https://github.com/datagouv/datagouv-dags/pull/948))
