"""Flood system status checker. Determines blue (clear) or gray (rainy) skies."""

import json
import logging
from datetime import datetime, timezone

import boto3
import s3fs

from sources import (
    MRMSChecker,
    NBMChecker,
    NWSFloodAlertChecker,
    USGSChecker,
    WPCEROChecker,
    WPCQPFChecker,
)

logging.basicConfig(level=logging.INFO, force=True)
logger = logging.getLogger(__name__)

CHECKERS = [
    NBMChecker,
    WPCQPFChecker,
    WPCEROChecker,
    NWSFloodAlertChecker,
    USGSChecker,
    MRMSChecker,
]

LIVE_STATUS_PREFIX = 's3://flood-warning/status/live/'
ARCHIVED_STATUS_PREFIX = 's3://flood-warning/status/archive/'

# Reaper gating policy: which EventBridge rules to disable in which sky mode.
REAPER_CONFIG_PATH = 's3://flood-warning/status/system-mode-rules-config.json'

# Rules mode_setter must never toggle. `every-hour-54-past` triggers this very
# function -- disabling it would prevent mode_setter from ever running again.
PROTECTED_RULES = {'every-hour-54-past'}

def archive_existing_status(fs: s3fs.S3FileSystem, live_prefix: str, archive_prefix: str):
    """Move existing blue.json or gray.json to archive with a timestamp suffix."""
    live_path = live_prefix.replace("s3://", "")

    try:
        existing = fs.ls(live_path, detail=False)
    except FileNotFoundError:
        logger.info("No existing status files to archive")
        return

    now_str = datetime.now(tz=timezone.utc).strftime("%Y%m%d_%H%M%S")

    for filepath in existing:
        filename = filepath.split("/")[-1]
        if filename not in ("blue.json", "gray.json"):
            continue

        base = filename.replace(".json", "")
        archive_name = f"{base}_{now_str}.json"
        archive_dest = f"{archive_prefix}{archive_name}"

        fs.copy(f"s3://{filepath}", archive_dest)
        fs.rm(f"s3://{filepath}")
        logger.info(f"Archived {filename} → {archive_name}")


def run_checks() -> list[dict]:
    """Instantiate and run all source checkers."""
    results = []
    for checker_cls in CHECKERS:
        try:
            result = checker_cls().check()
            results.append(result)
        except Exception as e:
            logger.error(f"Error running {checker_cls.__name__}: {e}", exc_info=True)
            results.append(
                {
                    "source": checker_cls.__name__,
                    "threshold_met": False,
                    "details": {"error": str(e)},
                }
            )
    return results


def determine_status(results: list[dict]) -> str:
    """Return 'gray' if any threshold is met, otherwise 'blue'."""
    return "gray" if any(r["threshold_met"] for r in results) else "blue"


def write_status(fs: s3fs.S3FileSystem, status: str, results: list[dict], live_prefix: str) -> dict:
    """Write the status JSON to the live prefix."""
    payload = {
        "status": status,
        "timestamp": datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sources": results,
    }

    path = f"{live_prefix}{status}.json"
    with fs.open(path, "w") as f:
        json.dump(payload, f, indent=2)

    logger.info(f"Wrote {status}.json to {path}")
    return payload


def load_reaper_config(fs: s3fs.S3FileSystem, config_path: str = REAPER_CONFIG_PATH) -> dict:
    """Load the reaper gating policy from S3. Returns {} if it is missing."""
    try:
        with fs.open(config_path) as f:
            return json.load(f)
    except FileNotFoundError:
        logger.warning(f"No reaper config at {config_path}; skipping rule toggling")
        return {}


def apply_rule_states(mode: str, config: dict) -> None:
    """Enable or disable gated EventBridge rules based on the current sky mode.

    Only rules listed in the config are touched; every other rule is left alone.
    A rule is disabled when `mode` is in its `disabled_in` list, else enabled.
    """
    gated_rules = config.get("gated_rules", {})
    if not gated_rules:
        return

    client = boto3.client("events")

    for rule_name, settings in gated_rules.items():
        if rule_name in PROTECTED_RULES:
            logger.warning(f"Refusing to toggle protected rule {rule_name}")
            continue
        try:
            if mode in settings.get("disabled_in", []):
                client.disable_rule(Name=rule_name)
                logger.info(f"{rule_name}: DISABLED for {mode} sky")
            else:
                client.enable_rule(Name=rule_name)
                logger.info(f"{rule_name}: ENABLED for {mode} sky")
        except Exception:
            logger.error(f"Failed to toggle {rule_name}", exc_info=True)


def handler(event=None, context=None):
    """AWS Lambda handler."""
    if event is None:
        event = {}

    fs = s3fs.S3FileSystem()

    # Step 1: Archive any existing status file
    archive_existing_status(fs, LIVE_STATUS_PREFIX, ARCHIVED_STATUS_PREFIX)

    # Step 2: Run source checks
    results = run_checks()

    # Step 3: Determine overall status
    status = determine_status(results)

    # Step 4: Write new status JSON
    payload = write_status(fs, status, results, LIVE_STATUS_PREFIX)

    # Step 5: Toggle gated reaper rules to match the current sky mode
    config = load_reaper_config(fs)
    apply_rule_states(status, config)

    return {
        "statusCode": 200,
        "body": payload,
    }
