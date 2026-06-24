import os
import logging
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from boto3.s3.transfer import TransferConfig

import config

class S3Storage:
    """
    Self-contained S3 and S3-compatible service (e.g., MinIO) storage manager.
    Encapsulates all file and prefix interactions, including optimized sync
    and self-healing routines.
    """
    def __init__(self, bucket_name, access_key=None, secret_key=None, endpoint_url=None, region_name=None):
        self.bucket = bucket_name
        
        # Build client arguments dictionary based on provided configs
        client_kwargs = {}
        if access_key:
            client_kwargs['aws_access_key_id'] = access_key
        if secret_key:
            client_kwargs['aws_secret_access_key'] = secret_key
        if endpoint_url:
            client_kwargs['endpoint_url'] = endpoint_url
        if region_name:
            client_kwargs['region_name'] = region_name
            
        # MinIO/S3 compatible signature version configuration
        client_kwargs['config'] = Config(signature_version='s3v4')
        
        self.client = boto3.client('s3', **client_kwargs)

    def verify_or_create_bucket(self):
        """
        Validates bucket availability, attempting to create the bucket if it is missing.
        """
        try:
            self.client.head_bucket(Bucket=self.bucket)
            logging.info(f"Verified S3 bucket '{self.bucket}' exists.")
        except ClientError as e:
            error_code = e.response.get('Error', {}).get('Code')
            if error_code in ['404', 'NoSuchBucket']:
                logging.info(f"S3 bucket '{self.bucket}' does not exist. Attempting to create it...")
                try:
                    region = self.client.meta.region_name
                    if region and region != 'us-east-1':
                        self.client.create_bucket(
                            Bucket=self.bucket,
                            CreateBucketConfiguration={'LocationConstraint': region}
                        )
                    else:
                        self.client.create_bucket(Bucket=self.bucket)
                    logging.info(f"Successfully created S3 bucket '{self.bucket}'.")
                except Exception as ce:
                    logging.critical(f"Failed to create S3 bucket '{self.bucket}': {str(ce)}")
                    raise
            else:
                logging.error(f"Error checking bucket '{self.bucket}': {str(e)}")
                raise

    def download_version_file(self, dest_path):
        """
        Retrieves the global version count tracking file from the S3 bucket.
        """
        try:
            self.client.download_file(self.bucket, "backup_version.txt", dest_path)
            logging.info("Downloaded backup_version.txt from S3.")
            return True
        except ClientError as e:
            error_code = e.response.get('Error', {}).get('Code')
            if error_code in ['404', 'NoSuchKey']:
                logging.info("backup_version.txt not found on S3. Starting version counter from scratch.")
            else:
                logging.warning(f"Error downloading backup_version.txt from S3: {str(e)}")
        except Exception as e:
            logging.warning(f"Failed to download backup_version.txt from S3: {str(e)}")
        return False

    def upload_version_file(self, src_path):
        """
        Uploads the local global version count tracking file to the S3 bucket.
        """
        try:
            self.client.upload_file(src_path, self.bucket, "backup_version.txt")
            logging.info("Uploaded backup_version.txt to S3.")
            return True
        except Exception as e:
            logging.error(f"Failed to upload backup_version.txt to S3: {str(e)}")
            return False

    def upload_directory(self, local_dir, s3_prefix):
        """
        Uploads all files in a local directory to S3 under the specified prefix.
        Optimized to skip files that already exist on S3 with the same size.
        """
        logging.info(f"Starting S3 sync: {local_dir} -> s3://{self.bucket}/{s3_prefix}")
        try:
            # Transfer config for concurrent multipart uploads
            transfer_config = TransferConfig(
                multipart_threshold=8 * 1024 * 1024, # 8MB
                max_concurrency=config.s3_concurrency,
                multipart_chunksize=8 * 1024 * 1024,
                use_threads=True
            )
            
            # Step 1: List all objects under the prefix to avoid redundant uploads
            existing_s3_files = {}
            paginator = self.client.get_paginator('list_objects_v2')
            for page in paginator.paginate(Bucket=self.bucket, Prefix=s3_prefix + '/'):
                if 'Contents' in page:
                    for obj in page['Contents']:
                        # Store both size and last modified timestamp
                        existing_s3_files[obj['Key']] = {
                            'Size': obj['Size'],
                            'LastModified': obj['LastModified']
                        }
                        
            # Step 2: Iterate over local files and sync
            for root, _, files in os.walk(local_dir):
                for file in files:
                    local_file_path = os.path.join(root, file)
                    rel_path = os.path.relpath(local_file_path, local_dir)
                    s3_key = f"{s3_prefix}/{rel_path}".replace(os.path.sep, '/')
                    
                    local_size = os.path.getsize(local_file_path)
                    local_mtime = os.path.getmtime(local_file_path)
                    
                    # Skip upload if file exists with same size and S3 object is newer than local file
                    if s3_key in existing_s3_files:
                        s3_obj = existing_s3_files[s3_key]
                        if s3_obj['Size'] == local_size and s3_obj['LastModified'].timestamp() >= local_mtime:
                            logging.info(f"File already exists on S3 and is up-to-date, skipping: {s3_key}")
                            continue
                        
                    logging.info(f"Uploading {local_file_path} ({local_size} bytes) to S3: {s3_key} using {config.s3_concurrency} threads")
                    self.client.upload_file(local_file_path, self.bucket, s3_key, Config=transfer_config)
            logging.info("S3 sync completed successfully.")
            return True
        except Exception as e:
            logging.exception(f"Error occurred during S3 sync to prefix {s3_prefix}: {str(e)}")
            return False

    def get_versions(self):
        """
        Lists and parses all version directories currently stored in S3.
        Returns a sorted list of tuples (version_number, version_prefix_name).
        """
        versions = []
        try:
            paginator = self.client.get_paginator('list_objects_v2')
            for page in paginator.paginate(Bucket=self.bucket, Prefix='version_'):
                if 'Contents' in page:
                    for obj in page['Contents']:
                        key = obj['Key']
                        parts = key.split('/')
                        if len(parts) > 1 and parts[0].startswith('version_'):
                            version_dir = parts[0]
                            sub_parts = version_dir.split('_')
                            if len(sub_parts) >= 3:
                                try:
                                    vnum = int(sub_parts[1])
                                    if (vnum, version_dir) not in versions:
                                        versions.append((vnum, version_dir))
                                except ValueError:
                                    continue
            versions.sort(key=lambda x: x[0])
        except Exception as e:
            logging.error(f"Error listing S3 versions: {str(e)}")
        return versions

    def delete_prefix(self, s3_prefix):
        """
        Deletes all objects under a given prefix in S3.
        """
        logging.info(f"Deleting all objects in S3 prefix: s3://{self.bucket}/{s3_prefix}/")
        try:
            paginator = self.client.get_paginator('list_objects_v2')
            prefix_with_slash = s3_prefix if s3_prefix.endswith('/') else s3_prefix + '/'
            
            for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix_with_slash):
                if 'Contents' in page:
                    delete_keys = [{'Key': obj['Key']} for obj in page['Contents']]
                    if delete_keys:
                        self.client.delete_objects(
                            Bucket=self.bucket,
                            Delete={'Objects': delete_keys}
                        )
            logging.info(f"S3 deletion of prefix '{prefix_with_slash}' completed.")
            return True
        except Exception as e:
            logging.error(f"Failed to delete S3 prefix '{s3_prefix}': {str(e)}")
            return False

    def find_version_dir(self, version_num):
        """
        Finds the exact S3 version folder name matching version_<version_num>_*.
        """
        prefix = f"version_{version_num}_"
        try:
            paginator = self.client.get_paginator('list_objects_v2')
            for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
                if 'Contents' in page:
                    for obj in page['Contents']:
                        key = obj['Key']
                        parts = key.split('/')
                        if len(parts) > 1 and parts[0].startswith(prefix):
                            return parts[0]
        except Exception as e:
            logging.error(f"Error searching S3 version {version_num}: {str(e)}")
        return None

    def download_directory(self, s3_prefix, local_dir):
        """
        Downloads all objects with the specified prefix to a local directory path.
        """
        logging.info(f"Downloading from S3: s3://{self.bucket}/{s3_prefix} -> {local_dir}")
        try:
            transfer_config = TransferConfig(
                multipart_threshold=8 * 1024 * 1024,
                max_concurrency=config.s3_concurrency,
                multipart_chunksize=8 * 1024 * 1024,
                use_threads=True
            )
            paginator = self.client.get_paginator('list_objects_v2')
            for page in paginator.paginate(Bucket=self.bucket, Prefix=s3_prefix + '/'):
                if 'Contents' in page:
                    for obj in page['Contents']:
                        key = obj['Key']
                        rel_path = os.path.relpath(key, s3_prefix)
                        if rel_path in ['.', '..']:
                            continue
                        local_file_path = os.path.join(local_dir, rel_path)
                        local_file_dir = os.path.dirname(local_file_path)
                        os.makedirs(local_file_dir, exist_ok=True)
                        
                        logging.info(f"Downloading {key} to {local_file_path}")
                        self.client.download_file(self.bucket, key, local_file_path, Config=transfer_config)
            logging.info("S3 directory download completed.")
            return True
        except Exception as e:
            logging.exception(f"Error downloading S3 prefix {s3_prefix} to {local_dir}: {str(e)}")
            return False

    def get_object_content(self, key):
        """
        Fetches the string content of an object in S3 directly.
        """
        try:
            resp = self.client.get_object(Bucket=self.bucket, Key=key)
            return resp['Body'].read().decode('utf-8').strip()
        except Exception as e:
            logging.error(f"Failed to fetch content for key {key}: {str(e)}")
            return None


def get_s3_storage():
    """
    Factory function to initialize and return S3Storage if environment variables are set.
    """
    bucket = os.environ.get('S3_BUCKET')
    if not bucket:
        return None
        
    access_key = os.environ.get('AWS_ACCESS_KEY_ID') or os.environ.get('S3_ACCESS_KEY')
    secret_key = os.environ.get('AWS_SECRET_ACCESS_KEY') or os.environ.get('S3_SECRET_KEY')
    endpoint_url = os.environ.get('S3_ENDPOINT_URL')
    region = os.environ.get('AWS_DEFAULT_REGION') or os.environ.get('AWS_REGION') or os.environ.get('S3_REGION')
    
    try:
        storage = S3Storage(bucket, access_key, secret_key, endpoint_url, region)
        storage.verify_or_create_bucket()
        return storage
    except Exception as e:
        logging.error(f"S3 Storage configuration exists but validation failed: {str(e)}. Running in local-only fallback.")
        return None
