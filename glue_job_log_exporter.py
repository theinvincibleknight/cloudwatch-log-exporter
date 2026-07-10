"""
AWS Glue Python Shell Job: CloudWatch Log Group Exporter to S3

Exports the previous day's logs for specified CloudWatch Log Groups to S3
in a structured date-partitioned format:
s3://<bucket>/AWSLogs/<loggroup_name>/<year>/<month>/<day>/

Schedule this job to run daily at midnight (or shortly after).
It always exports the previous full day (00:00 to 23:59:59 UTC).

Usage:
  - Deploy as a Glue Python Shell job (Python 3.9, 1 DPU max capacity)
  - Configure job parameters:
      --S3_BUCKET: Target S3 bucket name
      --LOG_GROUPS: Comma-separated list of log group names to export

IAM Role requires permissions for:
  - logs:CreateExportTask, logs:DescribeExportTasks
  - s3:PutObject on the target bucket
"""

import sys
import time
from datetime import datetime, timezone, timedelta

import boto3
from awsglue.utils import getResolvedOptions

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

args = getResolvedOptions(sys.argv, ["S3_BUCKET", "LOG_GROUPS"])

S3_BUCKET = args["S3_BUCKET"]
LOG_GROUPS = [lg.strip() for lg in args["LOG_GROUPS"].split(",") if lg.strip()]

# CloudWatch export task polling interval (seconds)
POLL_INTERVAL = 10

# Maximum wait time for a single export task (seconds)
MAX_TASK_WAIT = 3600

# ---------------------------------------------------------------------------
# AWS Clients
# ---------------------------------------------------------------------------

logs_client = boto3.client("logs")

# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------


def wait_for_export_task(task_id):
    """
    Poll the export task until it completes or fails.
    Returns True if successful, False otherwise.
    """
    elapsed = 0
    while elapsed < MAX_TASK_WAIT:
        response = logs_client.describe_export_tasks(taskId=task_id)
        tasks = response.get("exportTasks", [])

        if not tasks:
            print("    [WARN] Task %s not found" % task_id)
            return False

        status = tasks[0]["status"]["code"]

        if status == "COMPLETED":
            print("    [OK] Export task %s completed" % task_id)
            return True
        elif status in ("CANCELLED", "FAILED"):
            message = tasks[0]["status"].get("message", "No details")
            print(
                "    [FAIL] Export task %s status: %s - %s"
                % (task_id, status, message)
            )
            return False

        time.sleep(POLL_INTERVAL)
        elapsed += POLL_INTERVAL

    print("    [TIMEOUT] Export task %s exceeded max wait time" % task_id)
    return False


def build_s3_prefix(log_group_name, export_date):
    """
    Build the S3 destination prefix:
    AWSLogs/<loggroup_name>/<year>/<month>/<day>
    """
    clean_log_group = log_group_name.strip("/")

    prefix = "AWSLogs/{log_group}/{year}/{month}/{day}".format(
        log_group=clean_log_group,
        year=export_date.strftime("%Y"),
        month=export_date.strftime("%m"),
        day=export_date.strftime("%d"),
    )
    return prefix


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main():
    print("=" * 60)
    print("CloudWatch Log Group Exporter")
    print("=" * 60)
    print("S3 Bucket  : %s" % S3_BUCKET)
    print("Log Groups : %s" % LOG_GROUPS)
    print("=" * 60)

    if not LOG_GROUPS:
        print("[ERROR] No log groups specified. Set --LOG_GROUPS parameter.")
        sys.exit(1)

    # Calculate previous day's time window (full day, UTC)
    today_utc = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    yesterday_start = today_utc - timedelta(days=1)
    yesterday_end = today_utc  # exclusive (midnight today)

    from_time_ms = int(yesterday_start.timestamp() * 1000)
    to_time_ms = int(yesterday_end.timestamp() * 1000)

    print(
        "Export window: %s -> %s"
        % (yesterday_start.isoformat(), yesterday_end.isoformat())
    )

    # Build the S3 prefix for yesterday's date
    s3_date = yesterday_start

    total_tasks = 0
    total_succeeded = 0

    for log_group_name in LOG_GROUPS:
        print("\n" + "-" * 60)
        print("Processing: %s" % log_group_name)
        print("-" * 60)

        s3_prefix = build_s3_prefix(log_group_name, s3_date)
        print("  S3 Prefix: %s" % s3_prefix)

        try:
            response = logs_client.create_export_task(
                logGroupName=log_group_name,
                fromTime=from_time_ms,
                to=to_time_ms,
                destination=S3_BUCKET,
                destinationPrefix=s3_prefix,
            )
            task_id = response["taskId"]
            total_tasks += 1
            print("  Task created: %s" % task_id)

            # Wait for completion (only one export task allowed at a time)
            success = wait_for_export_task(task_id)
            if success:
                total_succeeded += 1

        except logs_client.exceptions.LimitExceededException:
            print("  [THROTTLE] LimitExceededException - waiting 60s before retry...")
            time.sleep(60)
            # Retry
            try:
                response = logs_client.create_export_task(
                    logGroupName=log_group_name,
                    fromTime=from_time_ms,
                    to=to_time_ms,
                    destination=S3_BUCKET,
                    destinationPrefix=s3_prefix,
                )
                task_id = response["taskId"]
                total_tasks += 1
                print("  Task created (retry): %s" % task_id)
                success = wait_for_export_task(task_id)
                if success:
                    total_succeeded += 1
            except Exception as e:
                print("  [ERROR] Retry failed for %s: %s" % (log_group_name, repr(e)))

        except Exception as e:
            print("  [ERROR] Failed to export %s: %s" % (log_group_name, repr(e)))

    print("\n" + "=" * 60)
    print("SUMMARY")
    print("  Export date                  : %s" % s3_date.strftime("%Y-%m-%d"))
    print("  Total export tasks created   : %d" % total_tasks)
    print("  Total export tasks succeeded : %d" % total_succeeded)
    print("=" * 60)


if __name__ == "__main__":
    main()
