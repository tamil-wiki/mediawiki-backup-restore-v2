# ==============================================================================
# ENTERPRISE BACKUP ENGINE: PERCONA XTRABACKUP 8.0 DOCKERFILE
# ==============================================================================
# Base Image: Clean, stable LTS release to avoid MariaDB engine package cross-pollution.
FROM ubuntu:22.04

LABEL maintainer="Thiruvengadam Sathiyaseelan"
LABEL description="Percona XtraBackup 8.0 based hot-physical backup engine for MySQL 8.x"

# Suppress interactive prompts during package installation phases
ENV DEBIAN_FRONTEND=noninteractive

# --- STEP 1: INSTALL RUNTIME CORE DEPENDENCIES ---
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    wget \
    gnupg2 \
    ca-certificates \
    lsb-release \
    python3 \
    python3-pip \
    python3-setuptools \
    # MySQL client tools required for XtraBackup to negotiate server handshakes
    mysql-client \
    && rm -rf /var/lib/apt/lists/*

# --- STEP 2: CONFIGURE PERCONA REPOSITORIES & TOOLS ---
ARG XTRABACKUP_PACKAGE=percona-xtrabackup-80
RUN wget https://repo.percona.com/apt/percona-release_latest.generic_all.deb \
    && dpkg -i percona-release_latest.generic_all.deb \
    && apt-get update \
    # Enable the Percona XtraBackup repository explicitly based on version
    && if [ "${XTRABACKUP_PACKAGE}" = "percona-xtrabackup-84" ]; then \
         percona-release setup pxb-84-lts; \
       else \
         percona-release setup pxb-80; \
       fi \
    && apt-get update && apt-get install -y --no-install-recommends \
    # Install the dedicated XtraBackup binary and high-performance decompression toolkit
    ${XTRABACKUP_PACKAGE} \
    && rm -rf /var/lib/apt/lists/* \
    && rm percona-release_latest.generic_all.deb

# --- STEP 3: INSTALL PYTHON AUTOMATION ORCHESTRATOR ---
RUN pip3 install --no-cache-dir schedule boto3

# --- STEP 4: STORAGE & RUNTIME LAYOUT DESIGN ---
# Define physical persistent mount spaces for target data output and source live files
VOLUME ["/backup", "/var/lib/mysql"]

WORKDIR /backup

# Copy your modular python scripts to the /scripts directory
COPY scripts /scripts
RUN chmod +x /scripts/backup.py /scripts/restore.py \
    && ln -sf /scripts/backup.py /usr/local/bin/backup_orchestrator.py

# --- STEP 5: CONTAINER BOOTSTRAP PIPELINE ---
# Transitions the container from an idle shell state to an active infrastructure daemon
ENTRYPOINT ["/scripts/backup.py"]
