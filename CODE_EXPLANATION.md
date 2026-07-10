# Code Explanation

## Overview

`glue_job_log_exporter.py` is an AWS Glue Python Shell job that automates the daily export of CloudWatch Log Groups to S3 with a clean, date-partitioned folder structure.

## Why This Exists

CloudWatch's `CreateExportTask` API exports logs to S3 but uses randomly generated task IDs as folder names, making it nearly impossible to find logs for a specific date without prior knowledge of the task ID. This job solves that by controlling the `destinationPrefix` to include a structured date path.

## Code Walkthrough

### 1. Parameter Resolution

```python
args = getResolvedOptions(sys.argv, ["S3_BUCKET", "LOG_GROUPS"])

S3_BUCKET = args["S3_BUCKET"]
LOG_GROUPS = [lg.strip() for lg in args["LOG_GROUPS"].split(",") if lg.strip()]
```

The job accepts two parameters passed via the Glue job configuration:
- `S3_BUCKET`: The destination bucket name
- `LOG_GROUPS`: A comma-separated string of log group names, split into a list

`getResolvedOptions` is a Glue utility that parses `--key value` style arguments from `sys.argv`.

### 2. Time Window Calculation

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

### 3. S3 Prefix Construction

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

### 4. Export Task Creation

```python
response = logs_client.create_export_task(
    logGroupName=log_group_name,
    fromTime=from_time_ms,
    to=to_time_ms,
    destination=S3_BUCKET,
    destinationPrefix=s3_prefix,
)
```

The `CreateExportTask` API is called with:
- The log group to export
- The time window (previous day)
- The S3 bucket and prefix

CloudWatch will write logs under the provided prefix, appending its own task-ID and stream-name subfolders.

### 5. Waiting for Task Completion

```python
def wait_for_export_task(task_id):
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

The function polls `DescribeExportTasks` every 10 seconds until the task either completes, fails, or hits the 1-hour safety timeout.

### 6. Throttle Handling

```python
except logs_client.exceptions.LimitExceededException:
    print("  [THROTTLE] LimitExceededException - waiting 60s before retry...")
    time.sleep(60)
    # Retry once
```

If despite our sequential logic a `LimitExceededException` occurs (e.g., another process triggered an export), the job waits 60 seconds and retries once.

### 7. Sequential Processing

```python
for log_group_name in LOG_GROUPS:
    # create export task
    # wait for it to finish
    # move to next
```

The main loop processes log groups one at a time. This is not a limitation of the script design — it's a hard constraint from the CloudWatch API (one active export per account).

## Flow Diagram

```
┌─────────────────────────────────────────────┐
│            Glue Job Starts                   │
│         (Triggered at midnight)              │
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
│  For each log group in LOG_GROUPS:           │
│                                              │
│  1. Build S3 prefix with date structure      │
│  2. Call CreateExportTask                    │
│  3. Poll DescribeExportTasks until done      │
│  4. Move to next log group                   │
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
| Sequential processing | CloudWatch API limitation (one export task at a time per account) |
| 10-second poll interval | Balances responsiveness with API call costs |
| 1-hour max wait | Safety limit to prevent infinite loops on stuck tasks |
| Single retry on throttle | Simple recovery without complex retry logic |
