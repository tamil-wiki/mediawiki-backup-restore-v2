# MediaWiki Backup & Restore Engine (v2)

An enterprise-grade, containerized hot physical backup and restore orchestrator designed for MySQL databases. It utilizes **Percona XtraBackup** (8.0 and 8.4 LTS) to perform non-blocking, crash-consistent database copies with native compression, remote S3/MinIO replication, and self-healing incremental workflows.

---

## 1. System Purpose & Architecture

### Purpose
Unlike logical backups (e.g., `mysqldump` or `pg_dump`), which lock tables, block writes, and create massive, slow-to-restore `.sql` files, this system performs **physical backups**. It directly copies the database files (`/var/lib/mysql`) on-the-fly. 
* **Zero Read/Write Downtime**: Transactions continue during backups.
* **Fast Recovery Time Objective (RTO)**: Physical restore runs at disk I/O speeds (no index rebuilding or SQL statements parsing).
* **Crash-Consistent**: Captures active log sequence numbers (LSN) during physical copies to guarantee transactional consistency on recovery.

### Compatible Databases
* **MySQL 8.0.x** (supported via the `percona-xtrabackup-80` package)
* **MySQL 8.4 LTS** (supported via the `percona-xtrabackup-84` package)
* **Percona Server for MySQL 8.x**

> [!WARNING]
> This system is designed for **MySQL 8.0/8.4**. It is not compatible with **MySQL 5.7** or older, or with standard MariaDB engines (which require `mariabackup` instead).

---

### Architecture Workflows

#### A. Backup Lifecycle & Scheduling
The backup coordinator runs as a persistent daemon. On boot, it takes a base full backup and then schedules subsequent full and incremental backups.

```mermaid
graph TD
    A["Daemon Startup"] --> B["Run Self-Healing Sweep (Cleanup Incomplete)"]
    B --> C["Take Full Backup Baseline"]
    C -->|Success| D["Set Current Version Pointer"]
    C -->|Failure| E["Halt Daemon Operations"]
    D --> F["Daemon Scheduler Loop (schedule)"]
    F -->|Interval: FULL_BACKUP_INTERVAL| G["Create New Full Version"]
    F -->|Interval: INCREMENTAL_BACKUP_INTERVAL| H["Take Incremental Backup"]
    G -->|Update Pointer| D
    H -->|Layer on Last Valid Increment/Full| I["Update Version Folder"]
    I -->|S3 Active?| J["Sync version folder to S3"]
    G -->|S3 Active?| J
```

#### B. Restore Lifecycle
Restoration is a multi-stage, crash-safe operation that decompresses, prepares (applies logs), and restores the files while preserving file ownership and backing up pre-existing data.

```mermaid
graph TD
    Start["Run restore.py <version>"] --> CheckS3{"S3 Integration Active?"}
    CheckS3 -->|Yes| FetchS3["Find & download version folder from S3"]
    CheckS3 -->|No| FindLocal["Scan local backup directories"]
    FetchS3 --> Validate["Validate backups (check completed status files)"]
    FindLocal --> Validate
    Validate -->|Valid| TempDir["Create config.restore_tmp_dir"]
    Validate -->|Invalid| Abort["Abort Restore"]
    TempDir --> Decompress["Decompress Zstd files (--remove-original)"]
    Decompress --> Prepare["Apply full & incremental log changes sequentially"]
    Prepare --> SafeRollback["Run final rollback of uncommitted transactions"]
    SafeRollback --> DetectOwner["Detect original MYSQL_DATA_DIR owner UID/GID"]
    DetectOwner --> BackupOld["Backup current data to mysql_old_TIMESTAMP"]
    BackupOld --> CopyBack["Copy prepared files to MYSQL_DATA_DIR"]
    CopyBack --> Chown["Chown -R to original MySQL UID/GID"]
    Chown --> Success["Restore Successful! Start MySQL Server"]
```

---

## 2. Docker Image Operations

The engine uses a unified `Dockerfile` that builds specific images for XtraBackup 8.0 or 8.4 using Docker build arguments.

### Building Images Locally
```bash
# Build the XtraBackup 8.0 based image (for MySQL 8.0 databases)
docker build \
  --build-arg XTRABACKUP_PACKAGE=percona-xtrabackup-80 \
  -t tamilwiki/percona-backup-restore:80.0 .

# Build the XtraBackup 8.4 based image (for MySQL 8.4 LTS databases)
docker build \
  --build-arg XTRABACKUP_PACKAGE=percona-xtrabackup-84 \
  -t tamilwiki/percona-backup-restore:84.0 .
```

### Pushing to Image Registry
Once built, tag and push to your container registry:
```bash
docker push tamilwiki/percona-backup-restore:80.0
docker push tamilwiki/percona-backup-restore:84.0
```

---

## 3. Configuration Guide

The container is configured using environment variables. An example template is provided in [.env.example](file:///home/thiru/Documents/GitHub/mediawiki-backup-restore-v2/.env.example).

### Configuration Options

| Variable | Description | Default | Scope |
| :--- | :--- | :--- | :--- |
| `PYTHONUNBUFFERED` | Standard Python flag to force stdout/stderr streams to flush immediately. | `1` | Shared |
| `COMPRESS_THREADS` | Number of parallel worker threads used during `zstd` physical compression. | `3` | Shared |
| `BACKUP_DIR` | Mount path inside the container where backups are generated. | `/backup` | Shared |
| `MYSQL_USER` | Administrative MySQL user with backup permissions (typically `root`). | `root` | Shared |
| `S3_BUCKET` | The name of the remote S3 bucket. Setting this enables remote storage mode. | `None` | S3 |
| `S3_ACCESS_KEY` | Access key for authentication to S3 or MinIO. | `None` | S3 |
| `S3_SECRET_KEY` | Secret key for authentication to S3 or MinIO. | `None` | S3 |
| `S3_ENDPOINT_URL` | Custom endpoint URL (required for MinIO or self-hosted S3). | `None` | S3 |
| `S3_REGION` | AWS / S3 region identifier. | `us-east-1` | S3 |
| `PRIMARY_CRON_SCHEDULE` | Not directly parsed by script. Used as a reference. | `*/5 * * * *` | Reference |
| `PRIMARY_INCREMENTAL` | Flag to enable incremental tracking. | `true` | Primary |
| `PRIMARY_RETENTION_VERSIONS`| Number of complete historical versions (Full + Incrementals) to preserve. | `3` | Primary |
| `PRIMARY_FULL_BACKUP_INTERVAL`| Frequency of creating a new full backup baseline (in minutes). | `5` | Primary |
| `PRIMARY_INCREMENTAL_BACKUP_INTERVAL`| Frequency of taking incremental backups (in minutes). | `1` | Primary |
| `PRIMARY_MYSQL_HOST` | Network address/hostname of the primary database container. | `test-database` | Primary |
| `PRIMARY_MYSQL_PASSWORD_FILE`| Mount path of the Docker secret holding the primary DB root password. | `/run/secrets/...`| Primary |
| `PRIMARY_S3_CONCURRENCY` | Maximum concurrency (parallel threads) for S3 uploads. | `10` | Primary |
| `EXTERNAL_CRON_SCHEDULE` | Not directly parsed by script. Used as a reference. | `*/5 * * * *` | Reference |
| `EXTERNAL_INCREMENTAL` | Flag to enable incremental tracking for the external database. | `false` | External |
| `EXTERNAL_ONE_SHOT` | Configures the script to execute a single backup and terminate. | `true` | External |
| `EXTERNAL_MYSQL_HOST` | Network address/hostname of the external database. | `test-external...`| External |
| `EXTERNAL_MYSQL_PASSWORD_FILE`| Mount path of the Docker secret holding the external DB root password. | `/run/secrets/...`| External |

### Database Credentials Safety
The orchestrator retrieves database passwords securely from a file mount path (e.g. Docker Secrets or Kubernetes secrets).
1. It reads the raw password from `MYSQL_PASSWORD_FILE`.
2. It writes it to `~/.my.cnf` under the `[client]` block.
3. The configuration file `~/.my.cnf` is restricted to user-only read/write (`chmod 600`).
4. This ensures Percona XtraBackup can run passwords invisibly without exposing credentials in standard processes (`ps -ef`) or shell environment output.

---

## 4. Operating Instructions

### A. Taking Periodic Backups of the Primary DB
The primary backup service runs in daemon mode continuously (as configured by the `backup-primary` service in [docker-compose.yaml](file:///home/thiru/Documents/GitHub/mediawiki-backup-restore-v2/docker-compose.yaml)).

```bash
# Start the primary backup service in daemon mode
docker compose up -d backup-primary
```

* **Behavior**: The container boots, runs a baseline cleanup, performs an initial Full Backup, and then schedules subsequent backups at the intervals defined by `PRIMARY_FULL_BACKUP_INTERVAL` and `PRIMARY_INCREMENTAL_BACKUP_INTERVAL`.
* **State Preservation**: The container daemon will restart automatically (`restart: always`) if the machine reboots or crashes.

---

### B. Taking Occasional Backups of an External DB
For secondary, ad-hoc, or external databases, the system defines a manual profile (`backup-external` in [docker-compose.yaml](file:///home/thiru/Documents/GitHub/mediawiki-backup-restore-v2/docker-compose.yaml)) using `ONE_SHOT=true`.

```bash
# Execute a single one-off backup of the external DB and stop
docker compose run --rm backup-external
```

* **Behavior**: The container starts, executes one full baseline backup of the external database, syncs it to S3 (if enabled), and terminates. It does not run a background daemon or keep running.

---

### C. Restoring a Backup Version
To restore a backup, you run the `restore.py` script inside the container. 

> [!CAUTION]
> **Important Prerequisites before Restoration**:
> 1. You **MUST** stop the running MySQL database container before restoring to prevent data directory corruption.
> 2. The restore script will automatically back up current data to a backup folder before writing the new files.

```bash
# 1. Stop the target database container
docker compose stop test-database

# 2. Run the restore command (for example, restoring version 3)
docker compose run --rm --entrypoint "/scripts/restore.py 3" backup-primary

# 3. Restart the database container
docker compose start test-database
```

---

## 5. Storage Modes

The orchestrator supports two operational backends dynamically resolved at runtime.

### Local File System Mode
* **Trigger**: Activated if `S3_BUCKET` is empty or left undefined.
* **Storage Path**: Backups are written directly to `/backup` (mapped to `./backup/primary` or `./backup/external` on the host).
* **Retention**: Old version folders are deleted locally once the number of local backup folders exceeds `RETENTION_VERSIONS`.

### Remote S3-Compatible Mode
* **Trigger**: Activated when `S3_BUCKET` is configured with credentials.
* **Replication**: The orchestrator synchronizes backups to S3 under the prefix `version_<version_number>_<timestamp>/`.
* **Version Sync**: 
  - The tracking index file `backup_version.txt` is updated locally and synced to S3.
  - On restart or container migration, the daemon downloads `backup_version.txt` from S3. This ensures version numbering continues atomically without overlapping old backups.
* **Retention**: When `RETENTION_VERSIONS` is reached, the orchestrator issues bulk S3 deletion calls (`delete_objects`) to purge the oldest version prefix remotely, along with the local folder.

---

## 6. How Production Challenges Are Handled

Designing backups for production environments requires handling structural, network, and database constraints. The system has built-in safety controls:

### Thread Collision & Locking
* **Problem**: An incremental backup starts while a full backup baseline is still running.
* **Solution**: The orchestrator maintains an internal lock (`is_backup_in_progress = True`). If another backup starts, the scheduler skips it with a warning.
* **Atomic Version updates**: A file lock (`fcntl.flock(f, fcntl.LOCK_EX)`) is placed on `backup_version.txt` to prevent overlapping processes from editing version indices.

### Incomplete & Corrupted Backup Chains
* **Problem**: A backup container restarts midway through an incremental sync or full backup copy, leaving corrupt data.
* **Solution**:
  1. Every backup sub-directory writes a progress marker file (`full_backup_status.txt` or `incr_backup_status.txt`) set to `in_progress` and updated to `completed` only when the step completes.
  2. On boot, the system runs a **self-healing sweep** (`cleanup_incomplete_backups`).
  3. If a base full backup status is not `completed`, the orchestrator **deletes the entire version folder** (both locally and in S3).
  4. If an incremental backup status is not `completed`, it triggers a **cascading chain deletion** of that increment and all subsequent increments.
  5. If a full backup fails, the global runtime pointer is set to `None`, which immediately **blocks subsequent incremental schedules** from attaching to a corrupt baseline.

### Backup File Decompression & Prepare Pipeline
* **Problem**: MySQL cannot run directly on raw hot backups; it requires resolving uncommitted transactions.
* **Solution**:
  - The restore script creates a secure workspace (`config.restore_tmp_dir`).
  - It decompresses all backup parts using parallel `zstd` threads.
  - It runs `xtrabackup --prepare --apply-log-only` on the full backup.
  - It sequentially applies each incremental backup using `--incremental-dir`.
  - It performs a final prepare phase without `--apply-log-only` to roll back uncommitted transactions. This creates a fully prepared database folder that MySQL can read instantly.

### Safe Data Swapping & Permission Retention
* **Problem**: Copying back files can overwrite active files, and files copied as `root` prevent MySQL from booting.
* **Solution**:
  - The script checks the original POSIX owner UID/GID of the data directory.
  - It moves existing data files to an old backup directory (`mysql_old_TIMESTAMP`) to avoid physical data loss.
  - It copies the prepared files back and executes a recursive `chown -R` to restore original ownership (e.g. `mysql:mysql` or `999:999`), enabling MySQL to start smoothly.

---

## 7. Future Roadmap & Enhancements

* **Point-in-Time Recovery (PITR)**: Auto-sync binary logs (`mysqlbinlog`) to remote S3 storage to allow recovery to a specific timestamp between backups.
* **Backup Encryption**: Support for AES-256 symmetrical key encryption at rest directly via XtraBackup.
* **Failure Alerts**: Push instant webhooks (Slack, Microsoft Teams, or Discord) or emails if a backup baseline or increment reports a critical failure.
* **Automatic Restoration Dry-Runs**: Run a secondary container to perform a test prepare and boot sequence to verify data integrity automatically.
