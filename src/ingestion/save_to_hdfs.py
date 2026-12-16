
from pathlib import Path
import os
import subprocess

# Hadoop and Java installation paths
JAVA_HOME = r"C:\Program Files\Eclipse Adoptium\jdk-11.0.33.10001-hotspot"

HADOOP_HOME = r"C:\hadoop\hadoop-3.3.6\hadoop-3.3.6"

HDFS_CMD = Path(HADOOP_HOME) / "bin" / "hdfs.cmd"

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
LOCAL_DIR = PROJECT_ROOT / "data" / "processed"

# HDFS destination
HDFS_DIR = "/group-e-nids/processed"

# Datasets to upload
DATASETS = [
    "unsw_nb15",
    "bro_conn",
    "bro_dns"
]

# Prepare environment variables
ENV = os.environ.copy()
ENV["JAVA_HOME"] = JAVA_HOME
ENV["HADOOP_HOME"] = HADOOP_HOME
ENV["HADOOP_CONF_DIR"] = str(
    Path(HADOOP_HOME) / "etc" / "hadoop"
)
ENV["PATH"] = (
    str(Path(HADOOP_HOME) / "bin")
    + ";"
    + str(Path(JAVA_HOME) / "bin")
    + ";"
    + ENV.get("PATH", "")
)


def run_hdfs(args, check=True):
    """Run Hadoop commands through Windows cmd.exe."""

    command = (
        f'call "{HDFS_CMD}" '
        + subprocess.list2cmdline(args)
    )

    return subprocess.run(
        command,
        shell=True,
        check=check,
        env=ENV
    )


def save_to_hdfs():
    if not HDFS_CMD.exists():
        raise FileNotFoundError(
            f"HDFS command not found: {HDFS_CMD}"
        )

    # Check HDFS connection
    print("Checking HDFS connection...")
    run_hdfs(["dfs", "-ls", "/"])

    # Create destination directory if necessary
    run_hdfs(["dfs", "-mkdir", "-p", HDFS_DIR])

    for dataset in DATASETS:
        local_path = LOCAL_DIR / dataset
        hdfs_path = f"{HDFS_DIR}/{dataset}"

        print(f"\nProcessing: {dataset}")

        if not local_path.exists():
            raise FileNotFoundError(
                f"Local dataset not found: {local_path}"
            )

        # Check whether dataset already exists
        result = run_hdfs(
            ["dfs", "-test", "-e", hdfs_path],
            check=False
        )

        if result.returncode == 0:
            print(f"Already exists in HDFS: {dataset}")
            continue

        # Upload dataset
        run_hdfs([
            "dfs",
            "-put",
            str(local_path),
            HDFS_DIR
        ])

        print(f"Successfully uploaded: {dataset}")

    print("\nAll dataset upload checks completed!")


if __name__ == "__main__":
    save_to_hdfs()
