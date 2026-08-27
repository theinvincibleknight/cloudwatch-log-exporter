"""
AWS Glue Python Shell Job: CloudWatch Log Group Exporter to S3 (Multi-Region)

Exports the previous day's logs for specified CloudWatch Log Groups to S3
in a structured date-partitioned format:
s3://<bucket>/AWSLogs/<loggroup_name>/<year>/<month>/<day>/

Supports exporting log groups from multiple AWS regions in a single job run.
Each region's logs are exported to a bucket in that same region (CloudWatch
CreateExportTask requires the bucket to be in the same region as the log group).

Schedule this job to run daily at midnight (or shortly after).
It always exports the previous full day (00:00 to 23:59:59 UTC).

Usage:
  - Deploy as a Glue Python Shell job (Python 3.9, 1 DPU max capacity)
  - Configure job parameters:
      --EXPORT_CONFIG: Region-wise export configuration (see format below)

  EXPORT_CONFIG format (semicolon-separated entries):
      <region>|<s3_bucket>|<log_group_1>,<log_group_2>;  <region>|<s3_bucket>|<log_group_3>

  Example:
      ap-south-1|my-archive-bucket-aps1|app/prod,vpc-flow-logs;us-east-1|my-archive-bucket-use1|waf-logs

IAM Role requires permissions for:
  - logs:CreateExportTask, logs:DescribeExportTasks (in all target regions)
  - s3:PutObject on all target buckets
"""

import sys
import time
from datetime import datetime, timezone, timedelta

import boto3
from awsglue.utils import getResolvedOptions

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

args = getResolvedOptions(sys.argv, ["EXPORT_CONFIG"])

# CloudWatch export task polling interval (seconds)
POLL_INTERVAL = 10

# Maximum wait time for a single export task (seconds)
MAX_TASK_WAIT = 3600

# ---------------------------------------------------------------------------
# Parse Export Config
# ---------------------------------------------------------------------------


def parse_export_config(config_str):
    """
    Parse the EXPORT_CONFIG parameter into a structured list.

    Format: region|bucket|log_group1,log_group2;region|bucket|log_group3

    Returns:
        List of dicts: [{"region": str, "bucket": str, "log_groups": [str]}]
    """
    entries = []
    for entry in config_str.split(";"):
        entry = entry.strip()
        if not entry:
            continue
        parts = entry.split("|")
        if len(parts) != 3:
            print("[WARN] Skipping malformed config entry: %s" % entry)
            continue
        region = parts[0].strip()
        bucket = parts[1].strip()
        log_groups = [lg.strip() for lg in parts[2].split(",") if lg.strip()]
        if region and bucket and log_groups:
            entries.append({
                "region": region,
                "bucket": bucket,
                "log_groups": log_groups,
            })
    return entries


EXPORT_CONFIG = parse_export_config(args["EXPORT_CONFIG"])

# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------

# Cache for regional CloudWatch clients
_logs_clients = {}


def get_logs_client(region):
    """Get or create a CloudWatch Logs client for the specified region."""
    if region not in _logs_clients:
        _logs_clients[region] = boto3.client("logs", region_name=region)
    return _logs_clients[region]


def wait_for_export_task(logs_client, task_id):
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
    print("CloudWatch Log Group Exporter (Multi-Region)")
    print("=" * 60)

    if not EXPORT_CONFIG:
        print("[ERROR] No valid export config. Set --EXPORT_CONFIG parameter.")
        print("Format: region|bucket|log_group1,log_group2;region|bucket|log_group3")
        sys.exit(1)

    print("Configured regions:")
    for entry in EXPORT_CONFIG:
        print("  %s -> s3://%s/ (%d log groups)" % (
            entry["region"], entry["bucket"], len(entry["log_groups"])
        ))
    print("=" * 60)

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

    s3_date = yesterday_start

    total_tasks = 0
    total_succeeded = 0

    for entry in EXPORT_CONFIG:
        region = entry["region"]
        bucket = entry["bucket"]
        log_groups = entry["log_groups"]

        print("\n" + "=" * 60)
        print("Region: %s | Bucket: %s" % (region, bucket))
        print("=" * 60)

        logs_client = get_logs_client(region)

        for log_group_name in log_groups:
            print("\n" + "-" * 60)
            print("Processing: %s [%s]" % (log_group_name, region))
            print("-" * 60)

            s3_prefix = build_s3_prefix(log_group_name, s3_date)
            print("  S3 Prefix: %s" % s3_prefix)

            try:
                response = logs_client.create_export_task(
                    logGroupName=log_group_name,
                    fromTime=from_time_ms,
                    to=to_time_ms,
                    destination=bucket,
                    destinationPrefix=s3_prefix,
                )
                task_id = response["taskId"]
                total_tasks += 1
                print("  Task created: %s" % task_id)

                # Wait for completion (only one export task allowed at a time per account)
                success = wait_for_export_task(logs_client, task_id)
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
                        destination=bucket,
                        destinationPrefix=s3_prefix,
                    )
                    task_id = response["taskId"]
                    total_tasks += 1
                    print("  Task created (retry): %s" % task_id)
                    success = wait_for_export_task(logs_client, task_id)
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
