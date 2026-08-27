# Code Explanation

## Overview

`glue_job_log_exporter.py` is an AWS Glue Python Shell job that automates the daily export of CloudWatch Log Groups to S3 with a clean, date-partitioned folder structure. It supports exporting from multiple AWS regions in a single job run.

## Why This Exists

CloudWatch's `CreateExportTask` API exports logs to S3 but uses randomly generated task IDs as folder names, making it nearly impossible to find logs for a specific date without prior knowledge of the task ID. This job solves that by controlling the `destinationPrefix` to include a structured date path.

## Code Walkthrough

### 1. Parameter Resolution

```python
args = getResolvedOptions(sys.argv, ["EXPORT_CONFIG"])
```

The job accepts a single parameter `EXPORT_CONFIG` that contains all region, bucket, and log group mappings in a compact format.

`getResolvedOptions` is a Glue utility that parses `--key value` style arguments from `sys.argv`.

### 2. Config Parsing

```python
def parse_export_config(config_str):
    entries = []
    for entry in config_str.split(";"):
        parts = entry.split("|")
        region = parts[0].strip()
        bucket = parts[1].strip()
        log_groups = [lg.strip() for lg in parts[2].split(",") if lg.strip()]
        entries.append({"region": region, "bucket": bucket, "log_groups": log_groups})
    return entries
```

The config string format is: `region|bucket|log_group1,log_group2;region|bucket|log_group3`

This is parsed into a list of dictionaries, each representing a region's export configuration. The format avoids JSON to keep Glue job parameter values simple and readable.

### 3. Regional Client Caching

```python
_logs_clients = {}

def get_logs_client(region):
    if region not in _logs_clients:
        _logs_clients[region] = boto3.client("logs", region_name=region)
    return _logs_clients[region]
```

Since CloudWatch APIs are regional, we create separate boto3 clients for each region. Clients are cached in a dictionary to avoid recreating them for every log group in the same region.

### 4. Time Window Calculation

```python
today_utc = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
yesterday_start = today_utc - timedelta(days=1)
yesterday_end = today_utc
```

Since the job runs daily at midnight, it calculates "yesterday" as:
- **Start**: Yesterday at 00:00:00.000 UTC
- **End**: Today at 00:00:00.000 UTC (exclusive)

This gives a full 24-hour window. No state management (like SSM Parameter Store) is needed because the window is entirely deterministic based on execution time.

The timestamps are converted to milliseconds (epoch) because the CloudWatch API requires them in that format:

```python
from_time_ms = int(yesterday_start.timestamp() * 1000)
to_time_ms = int(yesterday_end.timestamp() * 1000)
```

### 5. S3 Prefix Construction

```python
def build_s3_prefix(log_group_name, export_date):
    clean_log_group = log_group_name.strip("/")
    prefix = "AWSLogs/{log_group}/{year}/{month}/{day}".format(
        log_group=clean_log_group,
        year=export_date.strftime("%Y"),
        month=export_date.strftime("%m"),
        day=export_date.strftime("%d"),
    )
    return prefix
```

This builds the structured prefix. For a log group named `my-app/prod` on January 15, 2025, the prefix becomes:

```
AWSLogs/my-app/prod/2025/01/15
```

The `strip("/")` handles log groups that start or end with slashes to avoid double-slash issues in the S3 path.

### 6. Export Task Creation

```python
response = logs_client.create_export_task(
    logGroupName=log_group_name,
    fromTime=from_time_ms,
    to=to_time_ms,
    destination=bucket,
    destinationPrefix=s3_prefix,
)
```

The `CreateExportTask` API is called with:
- The log group to export
- The time window (previous day)
- The S3 bucket (must be in the same region as the log group)
- The prefix controlling the folder structure

CloudWatch will write logs under the provided prefix, appending its own task-ID and stream-name subfolders.

### 7. Waiting for Task Completion

```python
def wait_for_export_task(logs_client, task_id):
    elapsed = 0
    while elapsed < MAX_TASK_WAIT:
        response = logs_client.describe_export_tasks(taskId=task_id)
        status = tasks[0]["status"]["code"]
        if status == "COMPLETED":
            return True
        elif status in ("CANCELLED", "FAILED"):
            return False
        time.sleep(POLL_INTERVAL)
        elapsed += POLL_INTERVAL
```

**Why wait?** CloudWatch only allows **one active export task per account at a time**. If you try to create a second task while one is running, you get a `LimitExceededException`. So we must wait for each task to finish before starting the next.

The function polls `DescribeExportTasks` every 10 seconds until the task either completes, fails, or hits the 1-hour safety timeout. Note that the regional client is passed in so it queries the correct region's export status.

### 8. Throttle Handling

```python
except logs_client.exceptions.LimitExceededException:
    time.sleep(60)
    # Retry once
```

If despite our sequential logic a `LimitExceededException` occurs (e.g., another process triggered an export), the job waits 60 seconds and retries once.

### 9. Multi-Region Sequential Processing

```python
for entry in EXPORT_CONFIG:
    region = entry["region"]
    bucket = entry["bucket"]
    logs_client = get_logs_client(region)

    for log_group_name in entry["log_groups"]:
        # create export task using regional client
        # wait for it to finish
        # move to next
```

The outer loop iterates through regions, the inner loop through log groups in that region. All processing is sequential because the one-active-export-task limit is per account (not per region).

## Flow Diagram

```
┌─────────────────────────────────────────────┐
│            Glue Job Starts                   │
│         (Triggered at midnight)              │
└─────────────────┬───────────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────────┐
│  Parse EXPORT_CONFIG into region entries     │
└─────────────────┬───────────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────────┐
│  Calculate time window:                      │
│  yesterday 00:00 UTC → today 00:00 UTC      │
└─────────────────┬───────────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────────┐
│  For each region entry:                      │
│    Create regional CloudWatch client         │
│                                              │
│    For each log group:                       │
│      1. Build S3 prefix with date structure  │
│      2. Call CreateExportTask                │
│      3. Poll DescribeExportTasks until done  │
│      4. Move to next log group               │
└─────────────────┬───────────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────────┐
│  Print summary and exit                      │
└─────────────────────────────────────────────┘
```

## Key Design Decisions

| Decision | Reason |
|----------|--------|
| Glue over Lambda | Lambda's 15-min timeout can't handle many log groups with wait times |
| No state management | Daily midnight schedule makes the time window deterministic |
| Multi-region single job | Avoids deploying separate jobs per region |
| Region-specific clients | CloudWatch APIs are regional; must use correct endpoint |
| Same-region buckets | CloudWatch API requirement — export destination must be in same region |
| Sequential processing | CloudWatch API limitation (one export task at a time per account) |
| Pipe-separated config | Simpler than JSON for Glue job parameters |
| 10-second poll interval | Balances responsiveness with API call costs |
| 1-hour max wait | Safety limit to prevent infinite loops on stuck tasks |
| Single retry on throttle | Simple recovery without complex retry logic |
| Client caching | Avoids recreating boto3 clients for each log group in same region |

## Notes on AWS Glue update-job API

When updating an existing Glue job via CLI (`aws glue update-job`), the API requires `Role` and `Command` fields to be present in the `--job-update` payload even if you're only changing `DefaultArguments`. Omitting them results in errors:

- `Command should not be null` — if `Command` is missing
- `Role should not be null or empty` — if `Role` is missing

This is a quirk of the Glue API — it doesn't merge with existing values for these required fields.

## Multi-Region Architecture

```
┌────────────────────────────────────────────────────────────┐
│              Glue Job (runs in ap-south-1)                  │
│                                                            │
│  ┌─────────────────────┐    ┌─────────────────────┐       │
│  │ CloudWatch Client    │    │ CloudWatch Client    │       │
│  │ (ap-south-1)        │    │ (us-east-1)          │       │
│  └──────────┬──────────┘    └──────────┬──────────┘       │
└─────────────┼──────────────────────────┼──────────────────┘
              │                          │
              ▼                          ▼
┌─────────────────────────┐  ┌─────────────────────────┐
│ CloudWatch Logs          │  │ CloudWatch Logs          │
│ (ap-south-1)            │  │ (us-east-1)              │
│                          │  │                          │
│ - app/prod              │  │ - waf-logs               │
│ - vpc-flow-logs         │  │                          │
└──────────┬──────────────┘  └──────────┬──────────────┘
           │                            │
           ▼                            ▼
┌─────────────────────────┐  ┌─────────────────────────┐
│ S3 Bucket                │  │ S3 Bucket                │
│ (ap-south-1)            │  │ (us-east-1)              │
│ my-archive-aps1         │  │ my-archive-use1          │
└─────────────────────────┘  └─────────────────────────┘
```

The Glue job runs in one region but creates CloudWatch clients pointing to other regions. The export task itself runs within CloudWatch's infrastructure in that target region, writing directly to the same-region S3 bucket. The Glue job just orchestrates (create task + poll status) — no data flows through it.
