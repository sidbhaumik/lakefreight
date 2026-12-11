# Demo: the whole pipeline, on real services

![lakefreight demo: discover, plan, unload to S3 with a reconciliation failure and its fix, register as Delta, query, and a delta pass](https://raw.githubusercontent.com/sidbhaumik/lakefreight/main/docs/demo.gif)

This walks through a complete migration of four tables, from a Snowflake account to S3, in about 30 minutes of hands-on time. The recording above is the same run, sped up: every command and every result is real. Follow along to see each step for yourself:

1. Discover the tables, with their sizes, clustering keys and sensitivity.
2. Plan the work with the pipeline's `plan` function, inside AWS.
3. Unload to S3 through Step Functions, where reconciliation fails one chunk on purpose, and fix it.
4. Register each table as Delta Lake and query it.
5. Catch up with a delta pass on a table that changed after its snapshot.

## The demo data

`examples/demo/setup.sql` builds a fictional travel company's tables, each chosen to show one part of lakefreight:

| Table | Rows | What it shows |
|---|---|---|
| `CATALOG.HOTEL_DIM` | 200 | No personal data: the INTERNAL zone |
| `CRM.TRAVELER` | 1,000 | Names, emails and birthdays: the PII zone |
| `BOOKINGS.RESERVATION` | 60,000 | Tokenized passports, swapped for clear values on the way out: the RESTRICTED zone. Three tokens are missing from the cross-reference, so reconciliation fails until you add one |
| `WEB.CLICK_EVENTS` | 100,000 | Still being written: read as of one snapshot, then caught up with a delta pass |

## What you need

- **A Snowflake account** and a role that can create databases, roles and integrations, such as `ACCOUNTADMIN` on a [trial account](https://signup.snowflake.com/).
- **An AWS account on a paid plan, in your Snowflake account's region.** Free-plan accounts block Snowflake from assuming roles in them; see [live validation](live-validation.md#first-run-free-plan-account).
- **OpenTofu or Terraform, the AWS CLI, and Python 3.11 or later.**
- About an hour, and well under a dollar of AWS charges. Snowflake usage comes out of a trial's free credits.

Install lakefreight with the extras the demo uses:

```bash
pip install "lakefreight[snowflake,delta]" duckdb
```

The commands run from a clone of the repository, which holds the demo files and the Terraform:

```bash
git clone https://github.com/sidbhaumik/lakefreight.git && cd lakefreight
```

## 1. Load the demo data

Run `examples/demo/setup.sql` in a Snowflake worksheet. It creates the `LAKEFREIGHT_DEMO` and `LAKEFREIGHT_DEMO_SECURE` databases.

## 2. Deploy the pipeline

Follow [infra/README.md](../infra/README.md), steps 1 to 6, with these Terraform variables:

```hcl
name       = "lakefreight"
aws_region = "us-east-2" # your Snowflake account's region

source_databases = ["LAKEFREIGHT_DEMO"]
xref_table       = "LAKEFREIGHT_DEMO_SECURE.PUBLIC.TOKEN_XREF"

# The demo tables are small: chunk anything over 500 KB into ~400 KB pieces.
full_threshold_bytes = 500000
target_chunk_bytes   = 400000

lanes = {
  LARGE      = { warehouse_size = "XSMALL", max_concurrency = 2 }
  SMALL      = { warehouse_size = "XSMALL", max_concurrency = 4 }
  RESTRICTED = { warehouse_size = "XSMALL", max_concurrency = 2 }
}

service_user_public_key = "MIIBIjANBgkqh..."
```

Then, in the control schema `LAKEFREIGHT.CONTROL`, run `sql/ddl/01_control_tables.sql`.

Write the settings for this deployment, adding the demo's discovery rules:

```bash
terraform -chdir=infra/terraform output -raw lakefreight_toml > lakefreight.toml
```

```bash
cat examples/demo/discover.toml >> lakefreight.toml
```

The demo's rules flag personal and restricted columns by name, because Snowflake takes hours to classify new tables. Read the comments in `discover.toml` before using rules like these on real data.

## 3. Discover and seed

```bash
lakefreight discover --database LAKEFREIGHT_DEMO --table LAKEFREIGHT.CONTROL.SOURCE_METADATA --connection <your connection>
```

`--connection` names a connection in `~/.snowflake/connections.toml`. Then, in a worksheet in `LAKEFREIGHT.CONTROL`, run `sql/ddl/02_seed_config.sql` with `FULL_THRESHOLD_BYTES` at its top set to `500000`, and flag the table that is still being written:

```sql
UPDATE EXTRACT_CONFIG SET STILL_WRITTEN = TRUE WHERE TABLE_NAME = 'CLICK_EVENTS';

SELECT TABLE_NAME, ZONE, STRATEGY, LANE, CHUNK_COLUMN, STILL_WRITTEN FROM EXTRACT_CONFIG ORDER BY ZONE;
```

| TABLE_NAME | ZONE | STRATEGY | LANE | CHUNK_COLUMN | STILL_WRITTEN |
|---|---|---|---|---|---|
| HOTEL_DIM | INTERNAL | FULL | SMALL | | false |
| CLICK_EVENTS | INTERNAL | CHUNKED | LARGE | EVENT_TS | true |
| TRAVELER | PII | FULL | SMALL | | false |
| RESERVATION | RESTRICTED | CHUNKED | RESTRICTED | LOAD_TS | false |

Each chunk column came from the table's clustering key, so every chunk will prune.

## 4. Plan the work

```bash
aws lambda invoke --function-name lakefreight-plan --cli-binary-format raw-in-base64-out --cli-read-timeout 900 --payload '{}' plan.json && cat plan.json
```

```json
{"kind": "BULK", "created": 10}
```

The function profiled the two large tables and split them into chunks. It read `CLICK_EVENTS` as of one snapshot, recorded in each of its work items.

## 5. Unload and reconcile

Start one execution per lane:

```bash
for lane in SMALL LARGE RESTRICTED; do aws stepfunctions start-execution --state-machine-arn "$(terraform -chdir=infra/terraform output -raw state_machine_arn)" --input "{\"lane\": \"$lane\"}"; done
```

Watch them in the Step Functions console. After a few minutes, SMALL and LARGE succeed and RESTRICTED fails with `LaneHadFailures`. Ask why:

```sql
SELECT CHUNK_ID, STATUS, LAST_ERROR FROM EXTRACT_WORK_ITEM WHERE LANE = 'RESTRICTED' ORDER BY 1;
```

| CHUNK_ID | STATUS | LAST_ERROR |
|---|---|---|
| 0001_202401_202508 | FAILED | 3 rows have a token with no xref match (threshold 0) |
| 0002_202509_202512 | RECONCILED | |
| null | RECONCILED | |

Three reservations hold a passport token the cross-reference doesn't know, so their clear values can't be sent. The chunk got no manifest, so nothing downstream will use its files. Add the token, then start the RESTRICTED lane again; it retries only the failed chunk:

```sql
INSERT INTO LAKEFREIGHT_DEMO_SECURE.PUBLIC.TOKEN_XREF VALUES ('TOK_UNKNOWN', 'P99999999');
```

Each chunk is now in S3: Parquet files under `chunk=<id>/run_id=<attempt>/`, and a `manifest.json` beside them once it reconciled.

## 6. Register and query

Register each table as Delta Lake, over the files already in S3:

```bash
lakefreight register --format delta --table-root s3://<egress bucket>/internal/LAKEFREIGHT_DEMO/WEB/CLICK_EVENTS
```

Do the same for `internal/LAKEFREIGHT_DEMO/CATALOG/HOTEL_DIM`, `pii/LAKEFREIGHT_DEMO/CRM/TRAVELER` and, in the restricted bucket, `restricted/LAKEFREIGHT_DEMO/BOOKINGS/RESERVATION`. Then query them with DuckDB:

```bash
python examples/demo/query.py s3://<egress bucket>/internal/LAKEFREIGHT_DEMO/CATALOG/HOTEL_DIM s3://<egress bucket>/pii/LAKEFREIGHT_DEMO/CRM/TRAVELER s3://<restricted bucket>/restricted/LAKEFREIGHT_DEMO/BOOKINGS/RESERVATION s3://<egress bucket>/internal/LAKEFREIGHT_DEMO/WEB/CLICK_EVENTS
```

```
hotel_dim      version 0      200 rows  1 files
traveler       version 0    1,000 rows  1 files
reservation    version 0   60,000 rows  3 files
click_events   version 0  100,000 rows  4 files

reservation: 0 passports still tokenized, 5 NULL tokens kept as NULL, 3 rows with the token added to the cross-reference
```

Every table has exactly Snowflake's row count. Every passport left in clear form, and the five reservations with no token kept a NULL.

## 7. Catch up with a delta pass

`examples/demo/changes.sql` changes `CLICK_EVENTS` after its snapshot: 50 new events, 20 deleted and 30 updated. Run it in a worksheet, then plan a change set and run the lane:

```bash
aws lambda invoke --function-name lakefreight-plan --cli-binary-format raw-in-base64-out --cli-read-timeout 900 --payload '{"changes": true}' plan.json && cat plan.json
```

The result lists one change set, for `CLICK_EVENTS`, and the three tables it skipped, because they were read live. Start the LARGE lane as before. The change set reconciles like a chunk, and must also balance: rows at the snapshot, plus inserts, minus deletes, equal rows now.

Register the change log, then apply it to the table in DuckDB:

```bash
lakefreight register --format delta --table-root s3://<egress bucket>/internal/_changes/LAKEFREIGHT_DEMO/WEB/CLICK_EVENTS
```

```bash
python examples/demo/query.py s3://<egress bucket>/internal/LAKEFREIGHT_DEMO/WEB/CLICK_EVENTS s3://<egress bucket>/internal/_changes/LAKEFREIGHT_DEMO/WEB/CLICK_EVENTS
```

```
The change log, and click_events with it applied (delete, then insert):
   ('DELETE', False, 20)
   ('DELETE', True, 30)
   ('INSERT', False, 50)
   ('INSERT', True, 30)
   click_events after the delta pass: 100,030 rows
```

That is `CLICK_EVENTS`'s count in Snowflake now. Each update shows as a delete of the old row and an insert of the new one.

## 8. Tear down

Follow [Tearing down](../infra/README.md#tearing-down) in the infra README: empty the egress buckets of every object version, then destroy. Then drop the demo databases:

```sql
DROP DATABASE LAKEFREIGHT_DEMO;
DROP DATABASE LAKEFREIGHT_DEMO_SECURE;
```

AWS keeps the deleted Secrets Manager secret for 7 days. To deploy again within that time, restore it with `aws secretsmanager restore-secret` and import it with `terraform import aws_secretsmanager_secret.snowflake <its ARN>` before applying.
