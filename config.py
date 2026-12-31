import os

# Network configuration
SERVER_HOST = "127.0.0.1"
SERVER_PORT = 8888

# Storage configuration
BASE_STORAGE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "storage")
DATANODE_NAMES = ["DataNode_1", "DataNode_2", "DataNode_3"]

# HDFS Replication configuration
REPLICATION_FACTOR = 2
CHUNK_SIZE = 64  # bytes per chunk

# Cache configuration
DEFAULT_CACHE_TTL = 2.0  # seconds
