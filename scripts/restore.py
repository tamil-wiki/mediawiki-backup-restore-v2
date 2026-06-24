#!/usr/bin/env python3
import os
import sys
import subprocess
import shutil
import logging
import glob
import tempfile
from datetime import datetime

# -----------------------------------------------------------------------------
# Logging configuration: logs are written both to a file and the console.
# -----------------------------------------------------------------------------
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s - %(message)s',
                    handlers=[logging.FileHandler("restore_debug.log"),
                              logging.StreamHandler()])

import config
import s3_storage

# -----------------------------------------------------------------------------
# Configuration mapping from shared config module
# -----------------------------------------------------------------------------
backup_base_dir = config.backup_base_dir
data_dir = config.mysql_data_dir
mariadb_user = config.mysql_user
mariadb_host = config.mysql_host
mariadb_password = config.mysql_password
mariabackup_bin = config.mariabackup_bin

# Setup temporary directory base path
if config.restore_tmp_dir:
    tmp_base_dir = config.restore_tmp_dir
else:
    tmp_base_dir = tempfile.gettempdir()

# -----------------------------------------------------------------------------
# Restoration Execution Helpers
# -----------------------------------------------------------------------------
def run_command(command_list):
    """
    Execute a shell command securely via array list without using shell=True.
    """
    logging.info(f"Executing command: {' '.join(command_list)}")
    try:
        subprocess.run(command_list, check=True)
        logging.info("Command succeeded.")
    except subprocess.CalledProcessError as e:
        logging.exception(f"Error executing command: {' '.join(command_list)}")
        raise

def find_backup_version_dir(version):
    """
    Locate the backup version directory matching the given version number.
    The backup directory name is expected to follow the pattern: 
    "version_<version>_<timestamp>"
    """
    pattern = os.path.join(backup_base_dir, f"version_{version}_*")
    dirs = glob.glob(pattern)
    if not dirs:
        logging.error(f"No backup directory found for version {version}.")
        return None
    if len(dirs) > 1:
        logging.warning(f"Multiple backup directories found for version {version}; using the first one: {dirs[0]}")
    return dirs[0]

def validate_backup_dir(version_dir):
    """
    Validate that the backup directory has a completed full backup and, if present, completed incremental backups.
    Returns a tuple of (full_backup_dir, [list_of_incremental_backup_dirs]) if valid; otherwise, None.
    """
    # Check for full backup directory (expected to be named "full_<timestamp>")
    full_dirs = [d for d in os.listdir(version_dir) if d.startswith("full_")]
    if not full_dirs:
        logging.error("No full backup directory found in the version directory.")
        return None
    full_backup_dir = os.path.join(version_dir, full_dirs[0])
    status_file = os.path.join(full_backup_dir, "full_backup_status.txt")
    if not os.path.exists(status_file):
        logging.error(f"Full backup status file not found in {full_backup_dir}.")
        return None
    with open(status_file, "r") as f:
        status = f.read().strip()
    if status != "completed":
        logging.error(f"Full backup in {full_backup_dir} is not marked as completed. Status: {status}")
        return None

    # Validate incremental backups (if any)
    incr_dirs = [d for d in os.listdir(version_dir) if d.startswith("incr_")]
    incr_dirs.sort()  # sorted by name (timestamp)
    for incr in incr_dirs:
        incr_dir = os.path.join(version_dir, incr)
        status_file = os.path.join(incr_dir, "incr_backup_status.txt")
        if not os.path.exists(status_file):
            logging.error(f"Incremental backup status file not found in {incr_dir}.")
            return None
        with open(status_file, "r") as f:
            status = f.read().strip()
        if status != "completed":
            logging.error(f"Incremental backup in {incr_dir} is not marked as completed. Status: {status}")
            return None

    return full_backup_dir, [os.path.join(version_dir, d) for d in incr_dirs]

def decompress_backup(target_dir):
    """
    Decompress the backup files in the specified target directory.
    Uses --remove-original to optimize disk space so we do not store both compressed and uncompressed files.
    """
    logging.info(f"Decompressing backup files in {target_dir}...")
    command = [mariabackup_bin, "--decompress", "--remove-original", "--parallel=4", f"--target-dir={target_dir}"]
    run_command(command)
    logging.info(f"Decompression completed for {target_dir}")

def prepare_backup(full_backup_dir, incr_dirs, temp_dir):
    """
    Copy the backup to a temporary directory, decompress and prepare the backup:
      1. Copy the full backup directory (and incremental directories, if any) into temp_dir.
      2. Decompress the backup files in the temporary directory.
      3. Run 'xtrabackup --prepare --apply-log-only' on the full backup.
      4. Sequentially apply each incremental backup with --apply-log-only.
      5. Run a final 'xtrabackup --prepare' without --apply-log-only to roll back uncommitted transactions.
    Returns the path to the prepared full backup in temp_dir.
    """
    logging.info("Copying backup files to temporary directory for preparation...")
    temp_backup_dir = os.path.join(temp_dir, os.path.basename(full_backup_dir))
    shutil.copytree(full_backup_dir, temp_backup_dir)
    logging.info(f"Copied full backup to {temp_backup_dir}")

    temp_incr_dirs = []
    for incr in incr_dirs:
        temp_incr = os.path.join(temp_dir, os.path.basename(incr))
        shutil.copytree(incr, temp_incr)
        temp_incr_dirs.append(temp_incr)
        logging.info(f"Copied incremental backup to {temp_incr}")

    decompress_backup(temp_backup_dir)
    for temp_incr in temp_incr_dirs:
        decompress_backup(temp_incr)
    
    logging.info("Preparing the full backup in temporary directory with --apply-log-only...")
    command = [mariabackup_bin, "--prepare", "--apply-log-only", f"--target-dir={temp_backup_dir}"]
    run_command(command)
    for temp_incr in temp_incr_dirs:
        logging.info(f"Applying incremental backup from {temp_incr} with --apply-log-only...")
        command = [mariabackup_bin, "--prepare", "--apply-log-only", f"--target-dir={temp_backup_dir}", f"--incremental-dir={temp_incr}"]
        run_command(command)
    logging.info("Running final rollback phase on the prepared backup...")
    command = [mariabackup_bin, "--prepare", f"--target-dir={temp_backup_dir}"]
    run_command(command)
    logging.info("Backup preparation in temporary directory completed.")
    return temp_backup_dir

def backup_existing_data():
    """
    Move current files from the data directory to a backup directory adjacent to the data dir.
    Since data_dir is a mount point, we cannot rename it directly, so we move its contents.
    """
    if os.path.exists(data_dir) and os.listdir(data_dir):
        backup_data_dir = os.path.join(os.path.dirname(data_dir), "mysql_old_" + datetime.now().strftime("%Y%m%d%H%M%S"))
        logging.info(f"Moving existing data files from {data_dir} to local old backup directory: {backup_data_dir}")
        os.makedirs(backup_data_dir, exist_ok=True)
        for item in os.listdir(data_dir):
            src = os.path.join(data_dir, item)
            dst = os.path.join(backup_data_dir, item)
            try:
                shutil.move(src, dst)
            except Exception as e:
                logging.warning(f"Could not move {src} to {dst}: {str(e)}")
        return backup_data_dir
    else:
        os.makedirs(data_dir, exist_ok=True)
        return None

def restore_backup(prepared_backup_dir):
    """
    Restore the backup by copying the prepared backup files from the temporary directory
    into the MariaDB data directory.
    """
    logging.info("Starting restore process. Ensure that MySQL is stopped before proceeding.")
    
    # Detect the original owner UID/GID of the data directory before moving contents
    uid = 0
    gid = 0
    try:
        if os.path.exists(data_dir):
            stat_info = os.stat(data_dir)
            uid = stat_info.st_uid
            gid = stat_info.st_gid
            logging.info(f"Detected original data directory owner UID: {uid}, GID: {gid}")
    except Exception as e:
        logging.warning(f"Could not stat {data_dir} to detect owner: {str(e)}. Defaulting to root (0:0)")

    backup_existing_data()
    logging.info("Copying prepared backup data to the data directory...")
    command = [mariabackup_bin, "--copy-back", f"--target-dir={prepared_backup_dir}", f"--datadir={data_dir}"]
    run_command(command)
    logging.info(f"Fixing ownership of the restored data to {uid}:{gid}...")
    command = ["chown", "-R", f"{uid}:{gid}", data_dir]
    run_command(command)
    logging.info("Restore process completed. You can now start the MySQL service.")

def main():
    """
    Main restore process:
      - Accepts a version number as a command-line argument.
      - Finds and validates the corresponding backup version directory.
      - If S3 integration is active, staging download from S3 is executed first.
      - Creates a temporary directory (configurable via RESTORE_TMP_DIR) and copies backup files there.
      - Decompresses and prepares the backup in the temporary directory.
      - Backs up the current data directory and restores the prepared backup.
      - Cleans up the temporary directory.
    """
    if len(sys.argv) < 2:
        logging.error("Usage: restore.py <version_number>")
        sys.exit(1)
    version = sys.argv[1]
    logging.info(f"Starting restore process for backup version {version}")

    version_dir = None
    
    # Initialize S3 storage client if active
    s3_store = s3_storage.get_s3_storage()
    if s3_store:
        logging.info("S3 integration active. Searching for target version prefix on remote bucket...")
        try:
            version_dir_name = s3_store.find_version_dir(version)
            if version_dir_name:
                version_dir = os.path.join(backup_base_dir, version_dir_name)
                logging.info(f"Found version directory in S3: {version_dir_name}. Downloading files locally...")
                os.makedirs(version_dir, exist_ok=True)
                download_success = s3_store.download_directory(version_dir_name, version_dir)
                if not download_success:
                    logging.error("Failed to complete S3 staging download. Falling back to local directories.")
                    version_dir = None
            else:
                logging.warning(f"Version {version} prefix not found in S3 bucket. Falling back to local directory scan.")
        except Exception as e:
            logging.exception(f"Error while retrieving backup from S3: {str(e)}. Falling back to local directory scan.")

    # Fall back to local search if S3 is inactive or key search failed
    if not version_dir:
        version_dir = find_backup_version_dir(version)
        if not version_dir:
            logging.error("Backup version directory not found. Aborting restore.")
            sys.exit(1)
        logging.info(f"Found backup version directory: {version_dir}")

    validated = validate_backup_dir(version_dir)
    if not validated:
        logging.error("Backup validation failed. Aborting restore.")
        sys.exit(1)
    full_backup_dir, incr_dirs = validated

    # Create a temporary directory for decompression and preparation.
    temp_dir = tempfile.mkdtemp(prefix="restore_", dir=tmp_base_dir)
    logging.info(f"Created temporary directory for restoration: {temp_dir}")
    try:
        prepared_backup_dir = prepare_backup(full_backup_dir, incr_dirs, temp_dir)
    except Exception as e:
        logging.exception("Failed during backup preparation. Aborting restore.")
        shutil.rmtree(temp_dir)
        sys.exit(1)

    try:
        restore_backup(prepared_backup_dir)
    except Exception as e:
        logging.exception("Restore process failed.")
        shutil.rmtree(temp_dir)
        sys.exit(1)

    try:
        shutil.rmtree(temp_dir)
        logging.info(f"Cleaned up temporary directory: {temp_dir}")
    except Exception as e:
        logging.exception("Failed to clean up temporary directory.")

if __name__ == "__main__":
    main()
