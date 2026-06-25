import os
import sys
import logging

# -----------------------------------------------------------------------------
# Configuration: Operational Thresholds & Fallback Infrastructure Parameters
# -----------------------------------------------------------------------------
# Target path where all generation backups and metadata tracks are permanently saved
backup_base_dir = os.environ.get('BACKUP_DIR', '/backup')

# Total number of complete historical versions (Full + associated Incrementals) to preserve
retention_versions = int(os.environ.get('RETENTION_VERSIONS', 3))

# Scheduling parameters measured explicitly in minutes
FULL_BACKUP_INTERVAL_MINUTES = int(os.environ.get('FULL_BACKUP_INTERVAL', 5))
INCREMENTAL_BACKUP_INTERVAL_MINUTES = int(os.environ.get('INCREMENTAL_BACKUP_INTERVAL', 1))

# Target MySQL 8.x Infrastructure Connectivity parameters
mysql_user = os.environ.get('MYSQL_USER', 'root')
mysql_host = os.environ.get('MYSQL_HOST', 'database')

# Safe extraction of MySQL Root/Administrative password from a protected secret mounting file path
try:
    password_file_path = os.environ.get('MYSQL_PASSWORD_FILE', '/run/secrets/db_root_password')
    with open(password_file_path, 'r') as file:
        mysql_password = file.read().strip()
    
    # Securely write credentials to ~/.my.cnf for standard client and XtraBackup authentication
    my_cnf_path = os.path.expanduser("~/.my.cnf")
    try:
        with open(my_cnf_path, "w") as f:
            f.write(f"[client]\npassword={mysql_password}\n")
        os.chmod(my_cnf_path, 0o600)
        logging.info("Successfully configured client credentials in ~/.my.cnf with secure permissions.")
    except Exception as ex:
        logging.warning(f"Could not write credentials to {my_cnf_path}: {str(ex)}")
except Exception as e:
    logging.exception(f"CRITICAL INITIALIZATION ERROR: Failed to read database security password file from {password_file_path if 'password_file_path' in locals() else 'unknown'}.")
    sys.exit(1)

# Aliases to keep restore.py changes minimal
mariadb_password = mysql_password
mariadb_host = mysql_host

import shutil

# Dynamic path resolution targeting the Percona XtraBackup 8.x operational binary
xtrabackup_bin = shutil.which("xtrabackup") or shutil.which("mariabackup") or "/usr/bin/xtrabackup"
mariabackup_bin = xtrabackup_bin

# S3 Concurrency configuration
# Optimal for 500MB+ transfers: e.g. 10 concurrent threads
s3_concurrency = int(os.environ.get('S3_CONCURRENCY', 10))

# Parallel processing CPU worker threads allocation for high-performance zstd block operations
compress_threads = int(os.environ.get('COMPRESS_THREADS', 4))

# Global persistent configuration text file tracking clean incrementing version sequence counters
version_file = os.path.join(backup_base_dir, "backup_version.txt")

# Data directory where MySQL stores its files. Make sure MySQL is stopped!
mysql_data_dir = os.environ.get('MYSQL_DATA_DIR', '/var/lib/mysql')

# Temporary directory for restoration can be configured. If not set, use system temp directory.
restore_tmp_dir = os.environ.get('RESTORE_TMP_DIR')
