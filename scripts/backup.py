#!/usr/bin/env python3
import os
import time
import subprocess
import shutil
import logging
import schedule
import signal
import sys
import fcntl
import threading
from datetime import datetime
from pathlib import Path
from typing import List, Tuple, Optional, Any

# -----------------------------------------------------------------------------
# Logging Configuration: Dual Sink routing (Persistent File + Live Console)
# -----------------------------------------------------------------------------
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s - %(message)s',
                    handlers=[logging.FileHandler("debug.log"),
                              logging.StreamHandler()])

import config
import s3_storage

# Global S3 storage client interface
s3_store = None

# Process lock flag protecting against race conditions from overlapping backup tasks
is_backup_in_progress = False

# Active environment pointer identifying the current version path generation target block
current_version_dir = None

# -----------------------------------------------------------------------------
# Storage Backend Initialization
# -----------------------------------------------------------------------------
def init_s3() -> None:
    """
    Initializes S3/MinIO client storage if configured in the environment,
    and synchronizes the version tracking index file.
    """
    global s3_store
    s3_store = s3_storage.get_s3_storage()
    if s3_store:
        logging.info("S3 integration active. Syncing baseline version counter file...")
        s3_store.download_version_file(config.version_file)
    else:
        logging.info("S3 configuration not found or validation failed. Operating in local-only mode.")

# -----------------------------------------------------------------------------
# Utility & Metadata Lineage Validation Handlers
# -----------------------------------------------------------------------------
def get_next_version() -> int:
    """
    Tracks and increments execution version counts inside a tracking file.
    
    Includes comprehensive error checking to gracefully intercept, log, and recover
    the state index by defaulting safely to base 0 if truncation or corruption happens.
    Also synchronizes the tracking sequence number to S3.
    """
    version = 0
    version_file = Path(config.version_file)
    try:
        # Create file if it doesn't exist
        if not version_file.exists():
            version_file.write_text("0")
                
        with open(version_file, "r+") as f:
            # Apply exclusive file lock to prevent race conditions
            fcntl.flock(f.fileno(), fcntl.LOCK_EX)
            try:
                content = f.read().strip()
                if content:
                    version = int(content)
                    logging.info(f"Successfully loaded current version counter reference: {version}")
                
                version += 1
                f.seek(0)
                f.truncate()
                f.write(str(version))
                f.flush()
                logging.info(f"Atomically updated and saved next tracking sequence version to disk: version_{version}")
            finally:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
                
        if s3_store:
            s3_store.upload_version_file(str(version_file))
    except Exception as e:
        logging.warning(f"Version control tracking file corrupt or blank ({str(e)}). Resetting baseline index to 0.")
        version = 0
        
    return version

def _read_status(status_file: Path) -> str:
    """
    Reads the status from a file, returning empty string on error or missing file.
    """
    try:
        if status_file.exists():
            return status_file.read_text().strip()
    except Exception as e:
        logging.warning(f"Failed to read status file {status_file}: {e}")
    return ""

def _safe_remove_tree(path: Path) -> bool:
    """
    Safely deletes a directory tree, returning True if successful.
    """
    if path.exists():
        try:
            shutil.rmtree(path)
            return True
        except Exception as e:
            logging.exception(f"Failed to remove directory tree {path}: {str(e)}")
    return False

def _cleanup_incomplete_s3_backups(store: Any) -> None:
    """
    Cleans up incomplete full or incremental backups in S3 and matches them with local deletion.
    """
    try:
        versions_in_s3 = store.get_versions()
        for vnum, version_dir in versions_in_s3:
            _cleanup_single_s3_version(store, version_dir)
    except Exception as e:
        logging.exception("Error executing automated S3-based cleanup sweeps.")

def _cleanup_single_s3_version(store: Any, version_dir: str) -> None:
    """
    Evaluates backup status tags in S3 for a single version directory, purging broken lineages.
    """
    # Retrieve all files under this version prefix in S3
    paginator = store.client.get_paginator('list_objects_v2')
    objects = []
    for page in paginator.paginate(Bucket=store.bucket, Prefix=version_dir + '/'):
        if 'Contents' in page:
            objects.extend(page['Contents'])
    
    full_status_key = None
    incr_status_keys = {}
    full_dir = None
    
    for obj in objects:
        key = obj['Key']
        parts = key.split('/')
        if len(parts) > 2:
            sub_dir = parts[1]
            filename = parts[-1]
            if sub_dir.startswith("full_"):
                full_dir = sub_dir
                if filename == "full_backup_status.txt":
                    full_status_key = key
            elif sub_dir.startswith("incr_"):
                if filename == "incr_backup_status.txt":
                    incr_status_keys[sub_dir] = key
                    
    remove_entire_version = False
    
    # Check baseline full backup status
    if full_status_key:
        status_content = store.get_object_content(full_status_key)
        if status_content != "completed":
            logging.info(f"Incomplete full backup status flag encountered in S3: {version_dir}/{full_dir}")
            remove_entire_version = True
    else:
        logging.info(f"Structural anomaly: S3 folder {version_dir} contains no baseline full status.")
        remove_entire_version = True
        
    # If baseline is broken, purge the entire version prefix
    if remove_entire_version:
        logging.info(f"Purging completely unstable generation lineage directory track from S3: {version_dir}")
        store.delete_prefix(version_dir)
        
        # Also prune locally if it exists
        local_version_path = Path(config.backup_base_dir) / version_dir
        _safe_remove_tree(local_version_path)
        return
        
    # Walk through incremental backups and run cascading deletes on failure nodes
    sorted_incrs = sorted(list(incr_status_keys.keys()))
    flag_incomplete_found = False
    
    for incr_dir in sorted_incrs:
        status_key = incr_status_keys[incr_dir]
        if flag_incomplete_found:
            logging.info(f"Cascading S3 chain deletion triggered. Purging unstable chronological node: {version_dir}/{incr_dir}")
            store.delete_prefix(f"{version_dir}/{incr_dir}")
            
            # Sync local cleanup
            local_incr_path = Path(config.backup_base_dir) / version_dir / incr_dir
            _safe_remove_tree(local_incr_path)
            continue
            
        status_content = store.get_object_content(status_key)
        if status_content != "completed":
            flag_incomplete_found = True
            logging.info(f"Cascading S3 chain deletion triggered. Purging unstable chronological node: {version_dir}/{incr_dir}")
            store.delete_prefix(f"{version_dir}/{incr_dir}")
            
            # Sync local cleanup
            local_incr_path = Path(config.backup_base_dir) / version_dir / incr_dir
            _safe_remove_tree(local_incr_path)

def _cleanup_incomplete_local_backups() -> None:
    """
    Sweeps local backup directories, removing incomplete or corrupt versions.
    """
    backup_base = Path(config.backup_base_dir)
    if not backup_base.exists():
        logging.info(f"Target directory path {backup_base} is clear. Skipping purge scans.")
        return

    for version_name in os.listdir(backup_base):
        full_version_path = backup_base / version_name
        if not full_version_path.is_dir() or not version_name.startswith("version_"):
            continue

        try:
            _cleanup_single_local_version(full_version_path, version_name)
        except Exception as e:
            logging.exception(f"Internal error processing optimization cleanup checks inside target: {version_name}")

def _cleanup_single_local_version(full_version_path: Path, version_name: str) -> None:
    """
    Evaluates and purges incomplete local directories within a single version context.
    """
    remove_entire_version = False
    
    # Validate baseline consistency state for the Full Backup block
    full_dirs = [d for d in os.listdir(full_version_path) if d.startswith("full_")]
    if full_dirs:
        full_backup_dir = full_version_path / full_dirs[0]
        status_file = full_backup_dir / "full_backup_status.txt"
        if _read_status(status_file) != "completed":
            logging.info(f"Incomplete full backup detected (missing or invalid state marker): {full_backup_dir}")
            remove_entire_version = True
    else:
        logging.info(f"Structural anomaly: Folder {version_name} contains no baseline full directory.")
        remove_entire_version = True

    # If base data is evaluated as invalid, drop the entire generation path context immediately
    if remove_entire_version:
        _safe_remove_tree(full_version_path)
        logging.info(f"Purged completely unstable generation lineage directory track from disk: {version_name}")
        return

    # Track, evaluate, and prune broken downstream Incremental Chains
    incr_paths = [full_version_path / d for d in os.listdir(full_version_path) if d.startswith("incr_")]
    incr_paths.sort(key=lambda p: p.stat().st_mtime)
    
    flag_incomplete_found = False
    for incr_dir in incr_paths:
        status_file = incr_dir / "incr_backup_status.txt"
        if _read_status(status_file) != "completed":
            flag_incomplete_found = True

        # Cascading Purge: If any link breaks, prune it and every single child dependent that follows it
        if flag_incomplete_found:
            logging.info(f"Cascading chain deletion triggered. Purging unstable chronological node: {incr_dir}")
            _safe_remove_tree(incr_dir)

def cleanup_incomplete_backups() -> None:
    """
    Scans the backup directory to remove corrupted or broken backup trees.
    
    This function checks S3 status directories if S3 is active, pruning incomplete
    rotations or cascading increments. It then sweeps the local workspace directory
    to secure the overall recovery lineage.
    """
    logging.info("Initializing scanning routines to sweep for uncompleted or corrupt storage frames...")
    if s3_store:
        _cleanup_incomplete_s3_backups(s3_store)
    _cleanup_incomplete_local_backups()

def cleanup_old_versions() -> None:
    """
    Enforces maximum target data retention thresholds to preserve physical disk space.
    
    Sorts historical records numerically to drop older completed versions while keeping 
    the active lifecycle generation completely intact, syncing deletion states with S3.
    """
    logging.info("Running automated retention policy scan...")
    try:
        if s3_store:
            _cleanup_old_s3_versions(s3_store)
        else:
            _cleanup_old_local_versions()
    except Exception as e:
        logging.exception("Error executing automated data retention cleanup sweeps.")

def _cleanup_old_s3_versions(store: Any) -> None:
    """
    Enforces retention threshold for S3-synchronized backups.
    """
    versions = store.get_versions()
    logging.info(f"Active historical version logs tracked on S3: {len(versions)} / Max Limit: {config.retention_versions}")
    
    while len(versions) > config.retention_versions:
        old_version = versions.pop(0)[1]
        logging.info(f"Retention threshold reached. Removing old S3 backup folder: {old_version}")
        store.delete_prefix(old_version)
        
        # Also prune local copy if it exists
        local_path = Path(config.backup_base_dir) / old_version
        if _safe_remove_tree(local_path):
            logging.info(f"Also removed local copy of old archive data: {old_version}")

def _cleanup_old_local_versions() -> None:
    """
    Enforces retention threshold for local-only backups.
    """
    versions: List[Tuple[int, str]] = []
    backup_base = Path(config.backup_base_dir)
    if not backup_base.exists():
        return
        
    for d in os.listdir(backup_base):
        if d.startswith("version_"):
            parts = d.split("_")
            if len(parts) >= 3:
                try:
                    vnum = int(parts[1])
                    versions.append((vnum, d))
                except ValueError:
                    continue
                    
    versions.sort(key=lambda x: x[0])
    logging.info(f"Active historical version logs tracked on disk: {len(versions)} / Max Limit: {config.retention_versions}")
    
    while len(versions) > config.retention_versions:
        old_version = versions.pop(0)[1]
        path = backup_base / old_version
        if _safe_remove_tree(path):
            logging.info(f"Retention threshold reached. Successfully removed old historical archive data: {old_version}")

def run_backup_command(cmd_args: List[str]) -> None:
    """
    Safely executes Percona XtraBackup binaries via sub-process isolation loops.
    
    Injects sensitive password tokens using system environment maps to block process
    snooping leaks (`ps -aux`). Pipes stdout and stderr directly back to our application logs 
    for real-time visibility.
    """
    env = os.environ.copy()
    env["MYSQL_PWD"] = config.mysql_password
    
    # Redact secret credentials before writing execution details out to the log files
    logged_args = [arg if config.mysql_password not in arg else "******" for arg in cmd_args]
    logging.info(f"Launching Isolated Binary Command: {' '.join(logged_args)}")
    
    try:
        # Array parameters are mapped natively without shell wrappers to prevent command-injection risks
        process = subprocess.Popen(cmd_args, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        
        # Real-time streaming capture of XtraBackup outputs straight into the application logging engine
        stdout_data, stderr_data = process.communicate()
        
        if stdout_data:
            for line in stdout_data.splitlines():
                logging.info(f"[XtraBackup STDOUT] {line}")
                
        if process.returncode != 0:
            if stderr_data:
                for line in stderr_data.splitlines():
                    logging.error(f"[XtraBackup STDERR] {line}")
            raise subprocess.CalledProcessError(process.returncode, cmd_args)
            
        logging.info("Subprocess command execution successfully completed.")
    except subprocess.CalledProcessError as e:
        logging.error(f"CRITICAL: XtraBackup process exited with error status code: {e.returncode}")
        raise
    except Exception as e:
        logging.error(f"Unexpected operational loop failure during command execution: {str(e)}")
        raise

# -----------------------------------------------------------------------------
# Core Backup Pipeline Sequences
# -----------------------------------------------------------------------------
def take_full_backup() -> Optional[str]:
    """
    Generates an isolated, crash-consistent full hot physical backup using high-performance zstd blocks.
    
    Sets descriptive status markers ('in_progress' / 'completed') inside the backup folder to 
    ensure the orchestration loop can verify its integrity later.
    """
    global is_backup_in_progress
    if is_backup_in_progress:
        logging.warning("Backup execution request blocked: Thread collision averted as another job is running.")
        return None
        
    is_backup_in_progress = True
    version_dir_str: Optional[str] = None
    try:
        timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
        version = get_next_version()
        
        version_dir_name = f"version_{version}_{timestamp}"
        version_dir = Path(config.backup_base_dir) / version_dir_name
        version_dir.mkdir(parents=True, exist_ok=True)
        version_dir.chmod(0o700)
        logging.info(f"Created a fresh generation root layout directory: {version_dir}")

        full_backup_dir = version_dir / f"full_{timestamp}"
        full_backup_dir.mkdir(parents=True, exist_ok=True)
        full_backup_dir.chmod(0o700)
        logging.info(f"Targeted baseline full directory initialized: {full_backup_dir}")

        marker_file = full_backup_dir / "full_backup_status.txt"
        marker_file.write_text("in_progress")
        logging.info("Baseline state flag marked: in_progress")

        # Percona XtraBackup 8.x modern structural parameter configurations
        command = [
            config.xtrabackup_bin, "--backup",
            f"--user={config.mysql_user}",
            f"--host={config.mysql_host}",
            f"--target-dir={str(full_backup_dir)}",
            "--compress=zstd",
            f"--compress-threads={config.compress_threads}"
        ]
        
        # Fire isolated subprocess routine
        run_backup_command(command)

        marker_file.write_text("completed")
        logging.info(f"Baseline state flag updated: completed. Physical full backup stored: {full_backup_dir}")
        
        # Perform self-healing synchronization upload to S3 if configured
        if s3_store:
            s3_store.upload_directory(str(version_dir), version_dir_name)
            
        version_dir_str = str(version_dir)
            
    except Exception as e:
        logging.exception(f"CRITICAL ERROR: Failed to execute baseline full physical database sequence: {str(e)}")
        version_dir_str = None  # Force return trace to None to alert parent callers that execution crashed
    finally:
        is_backup_in_progress = False
        cleanup_old_versions()
        
    return version_dir_str

def _find_latest_completed_base(version_dir: Path) -> Optional[Path]:
    """
    Scans the version history backwards, ignoring/pruning any failed nodes,
    to find the latest successfully completed incremental or full backup folder.
    """
    # 1. Gather local incremental nodes sorted by creation time
    all_incrs = [version_dir / d for d in os.listdir(version_dir) if d.startswith("incr_")]
    all_incrs.sort(key=lambda p: p.stat().st_mtime)
    
    # 2. Iterate backwards to find the latest completed increment
    for incr_path in reversed(all_incrs):
        status_file = incr_path / "incr_backup_status.txt"
        if _read_status(status_file) == "completed":
            return incr_path
            
        # Clean up incomplete incremental directories encountered
        logging.warning(f"Incomplete incremental backup detected during base selection: {incr_path}. Pruning it.")
        _safe_remove_tree(incr_path)
            
    # 3. If no completed increment found, fallback to baseline full directory
    full_dirs = [d for d in os.listdir(version_dir) if d.startswith("full_")]
    if not full_dirs:
        logging.error("Structural mapping error: Cannot append incremental changes without a baseline full folder.")
        return None
        
    full_backup_dir = version_dir / full_dirs[0]
    status_file = full_backup_dir / "full_backup_status.txt"
    if _read_status(status_file) == "completed":
        return full_backup_dir
        
    return None

def take_incremental_backup() -> Optional[str]:
    """
    Calculates differential physical change deltas tracking changes against the last healthy node.
    
    Robust Incremental Recovery: Scans the version history backwards, ignoring/pruning any failed
    nodes, to find the latest successfully completed node to base itself on.
    """
    global is_backup_in_progress, current_version_dir
    
    # CRITICAL SECURITY LOCK: Block running incremental extensions if a generational rotation failed
    if current_version_dir is None:
        logging.error("Incremental execution aborted: Active tracking state pointer is Null (Preceding Full Backup likely failed).")
        return None
        
    if is_backup_in_progress:
        logging.warning("Incremental execution skipped: Active operation pipeline currently locked.")
        return None

    logging.info(f"Initializing differential scan targeting active operational lineage: {current_version_dir}")

    try:
        version_dir = Path(current_version_dir)
        # Double check targeted generation layout still exists physically on the disk environment
        if not version_dir.exists():
            logging.critical(f"Lineage Fault: Active target tracking generation directory vanished from disk: {current_version_dir}")
            current_version_dir = None
            return None

        base_backup_dir = _find_latest_completed_base(version_dir)
        if not base_backup_dir:
            logging.error("No valid completed base backup (full or incremental) found to layer on.")
            return None
            
        logging.info(f"Lineage verification complete: Layering incremental step directly on top of base node: {base_backup_dir}")

        is_backup_in_progress = True
        timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
        incremental_backup_dir = version_dir / f"incr_{timestamp}"
        incremental_backup_dir.mkdir(parents=True, exist_ok=True)
        incremental_backup_dir.chmod(0o700)

        marker_file = incremental_backup_dir / "incr_backup_status.txt"
        marker_file.write_text("in_progress")
        logging.info("Created incremental snapshot directory. State marked: in_progress")

        # Compile differential execution runtime parameters
        command = [
            config.xtrabackup_bin, "--backup",
            f"--user={config.mysql_user}",
            f"--host={config.mysql_host}",
            f"--target-dir={str(incremental_backup_dir)}",
            f"--incremental-basedir={str(base_backup_dir)}",
            "--compress=zstd",
            f"--compress-threads={config.compress_threads}"
        ]
        
        run_backup_command(command)

        marker_file.write_text("completed")
        logging.info(f"Incremental step calculated and securely locked down at: {incremental_backup_dir}")
        
        # Self-healing sync: Sync the entire version folder.
        # This automatically uploads the new increment and uploads any previously failed increments.
        if s3_store:
            version_dir_name = version_dir.name
            s3_store.upload_directory(str(version_dir), version_dir_name)
            
        return str(incremental_backup_dir)
            
    except Exception as e:
        logging.exception(f"Failed to calculate or save active differential physical delta segment: {str(e)}")
    finally:
        is_backup_in_progress = False
        
    return None

def create_new_version() -> None:
    """
    Executes a rotation shift by building a fresh full backup baseline.
    
    CRITICAL EDGE-CASE FIX: If the full backup fails to process, the global environment 
    pointer is set to Null (`None`). This guarantees that subsequent incremental tasks 
    cannot accidentally attach themselves to stale or corrupted historical trees.
    """
    global current_version_dir
    logging.info("Lifecycle trigger reached: Initializing a clean operational baseline version rotation...")
    new_version = take_full_backup()
    
    if new_version:
        current_version_dir = new_version
        logging.info(f"Rotation complete. Active lineage context shifted smoothly to: {current_version_dir}")
    else:
        current_version_dir = None
        logging.error("CRITICAL ROTATION FAULT: Baseline calculation crashed. Inactivating active environment context pointers to secure disk tracking states.")

def schedule_jobs() -> None:
    """
    Main orchestration engine responsible for parsing parameters and launching loop timers.
    """
    logging.info("Bootstrapping system components...")
    cleanup_incomplete_backups()
    
    global current_version_dir
    logging.info("Executing startup baseline snapshot routine...")
    current_version_dir = take_full_backup()
    
    if current_version_dir is None:
        logging.critical("PANIC: Initial database physical tracking sequence crashed at boot time. Halting daemon operations.")
        sys.exit(1)
    
    # Establish task intervals using configuration variables, wrapped in threads so scheduler is never blocked
    schedule.every(config.FULL_BACKUP_INTERVAL_MINUTES).minutes.do(lambda: threading.Thread(target=create_new_version).start())
    schedule.every(config.INCREMENTAL_BACKUP_INTERVAL_MINUTES).minutes.do(lambda: threading.Thread(target=take_incremental_backup).start())
    
    logging.info(f"Automation engine active: Full rotations set every {config.FULL_BACKUP_INTERVAL_MINUTES} mins. Incremental deltas set every {config.INCREMENTAL_BACKUP_INTERVAL_MINUTES} mins.")

def signal_handler(sig: int, frame: Any) -> None:
    """
    Intercepts system kill instructions to spin down active workers cleanly.
    """
    logging.info("OS exit signal intercepted. Closing open tracking streams and shutting down securely.")
    sys.exit(0)

# -----------------------------------------------------------------------------
# Runtime System Bootstrap Engine Entry Point
# -----------------------------------------------------------------------------
def main() -> None:
    # Bind process interrupt listeners to safely trap application close contexts
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)
    
    # Construct base workspace layout structures if missing
    os.makedirs(config.backup_base_dir, exist_ok=True)
    
    # Bootstrap S3 parameters and coordinate tracking file sync
    init_s3()
    
    # Check for ONE_SHOT mode before starting the daemon
    if os.environ.get('ONE_SHOT', 'false').lower() == 'true':
        logging.info("ONE_SHOT mode detected. Taking a single backup immediately.")
        cleanup_incomplete_backups()
        
        logging.info("Taking full backup baseline...")
        result = take_full_backup()
        if result:
            logging.info(f"ONE_SHOT full backup successfully completed at: {result}")
            sys.exit(0)
        else:
            logging.error("ONE_SHOT full backup failed.")
            sys.exit(1)

    # Fire up timing loops
    schedule_jobs()
    
    logging.info("Automated backup daemon is now online and tracking database metrics.")
    try:
        while True:
            schedule.run_pending()
            time.sleep(1)
    except Exception as e:
        logging.exception(f"Fatal unhandled crash killed the primary daemon loop: {str(e)}")
    finally:
        logging.info("Backup daemon offline.")

if __name__ == "__main__":
    main()