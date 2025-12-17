import os 
import subprocess
import logging

# ------------------ Logging Setup ------------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# ------------------ Run Stages ------------------
def run_stage(image_name: str, env_vars: dict = None) -> None:
    """
    Run a Docker container for a stage from the host.
    Mounts ./data to /data inside container.
    """
    logging.info(f"Starting stage: {image_name}")

    # Docker-compatible path
    data_path = os.path.abspath("data").replace("\\", "/")
    data_path = f'"{data_path}"'  # quote paths with spaces

    env_args = ""
    if env_vars:
        for k, v in env_vars.items():
            env_args += f"-e {k}={v} "

    command = f'docker run --rm -v {data_path}:/data {env_args}{image_name}'
    logging.info(f"Running: {command}")

    result = subprocess.run(command, shell=True)
    if result.returncode != 0:
        logging.error(f"Stage {image_name} failed!")
        raise RuntimeError(f"Stage {image_name} failed")
    logging.info(f"Stage {image_name} completed successfully.")

def main():
    # ------------------ Configurable Paths ------------------
    env_overrides = {
        "RAW_PATH": os.getenv("RAW_PATH", "/data/raw_csv/sensors.csv"),
        "RAW_ZONE": os.getenv("RAW_ZONE", "/data/raw_parquet/"),
        "PROCESSED_ZONE": os.getenv("PROCESSED_ZONE", "/data/processed/"),
        "ROLLING_PATH": os.getenv("ROLLING_PATH", "/data/features/rolling/"),
        "AGG_PATH": os.getenv("AGG_PATH", "/data/features/aggregated/")
    }

    logging.info("Pipeline configuration:")
    for k, v in env_overrides.items():
        logging.info(f"{k}: {v}")

    # ------------------ Run Stages ------------------
    run_stage("spark-ingest", env_overrides)
    run_stage("spark-transform", env_overrides)
    run_stage("spark-features", env_overrides)

    logging.info("Pipeline finished successfully.")

if __name__ == "__main__":
    main()
