# Setup paths for workspace 7405611654917779

All 45 files from the supplied ZIP are preserved byte for byte. Supply the following settings through notebook widgets or Job parameters; editing notebook code is unnecessary.

| File under `src/setup/` | Settings for the current workspace |
| --- | --- |
| `bootstrap/00-bootstrap-manual run.ipynb`, first active cell | `storage_account=pysparksurvivors3`; `container=capstone`; `storage_credential=custom_azuremanagedidentity_1797500685148` |
| `seeding_scripts/01_generate_adls_synthetic.ipynb` | Select the environment's `catalog`. Its input, output and manifest paths are derived automatically. |
| `seeding_scripts/02_seed_and_extract_mongo.ipynb` | Set `catalog`, `secret_scope=kv-pysparksurvivors3`, and the environment's `mongo_db`. |
| `seeding_scripts/03_generate_kafka_events.ipynb` | Set `catalog`, `secret_scope=kv-pysparksurvivors3`, `mongo_db`, `topic_orders`, and `topic_inventory`. |
| `seeding_scripts/04_kafka_to_adls.ipynb` | Set `catalog`, `secret_scope=kv-pysparksurvivors3`, `topic_orders`, and `topic_inventory`. Its landing/checkpoint paths are derived automatically. |

The bootstrap's saved defaults refer to `pysparksurvivors2` and `custom_storage`. The active external location in this workspace is `custom`, pointing to `abfss://capstone@pysparksurvivors3.dfs.core.windows.net/`, with the credential listed above. The additional `pysparksurvivors1` / `pysparksurvivors2` paths in later commented cells are inactive reference SQL.

The catalogs, schemas and volumes already exist, so bootstrap does not need to be run again. If it is needed later while reusing the existing external location, use `map_external_locations=NO`. Keep `sync_raw_from_dev=NO` when preserving ADLS files: `YES` can copy DEV raw files into empty TEST/PROD raw volumes. `CREATE ... IF NOT EXISTS` does not repoint an already-existing volume to a new storage account.

For DEV, the unchanged seeding notebooks resolve these paths:

```text
/Volumes/maven_dev/landing/raw_files
/Volumes/maven_dev/landing/synthetic_files
/Volumes/maven_dev/landing/_checkpoints
```

The first two volumes map to `landing/dev/raw_files` and `landing/dev/synthetic_files` in the existing `capstone` container on `pysparksurvivors3`. `_checkpoints` is a managed volume: its physical location contains Unity Catalog-generated IDs and should not be replaced with an invented `landing/dev/_checkpoints` ADLS path.

| Setting | DEV | TEST | PROD configuration reserved for later |
| --- | --- | --- | --- |
| `catalog` | `maven_dev` | `maven_test` | `maven_prod` |
| `mongo_db` | `maven_market` | `maven_market_test` | `maven_market_prod` |
| `topic_orders` | `online-orders` | `online-orders-test` | `online-orders-prod` |
| `topic_inventory` | `inventory-events` | `inventory-events-test` | `inventory-events-prod` |

Use `secret_scope=kv-pysparksurvivors3` in all three environments, as approved by the owner. PROD database/topics and runtime access have not been verified or provisioned by this preparation.

`seeding_scripts/utils/connections.py` accepts the secret scope from its callers and needs no path change. The `/Workspace{nb_path}` expressions in the seeders discover the current notebook location automatically. No Databricks workspace URL needs to be hardcoded there.

`00_drop_data_from_adls.ipynb` is a cleanup notebook, separate from the four seeding scripts. It can delete ADLS/checkpoint data and, depending on its widgets, MongoDB/Kafka data. It was not run and is excluded from this bundle's runtime uploads.

The new DAB supplies environment parameters without changing the original notebooks. Seeders 01–03 contain DEV raw-file fallbacks; the added preflight requires the selected environment's product, customer and store reference files before any source-writing job can proceed.
