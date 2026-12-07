"""Run this one file to start the services and run the whole pipeline.

  python run.py              full run with the real open data
  python run.py --sample     quick check with small made-up data
  python run.py --airflow    start Airflow and let it run the pipeline
  python run.py --stop       stop the services (data is kept)
  python run.py --reset      stop and delete all stored data

Only Docker and Python are needed on your computer.
"""
import argparse
import shutil
import subprocess
import sys
import time
from pathlib import Path


def compose(*args, check=True):
    command = ["docker", "compose", *args]
    print("> " + " ".join(command), flush=True)
    return subprocess.run(command, check=check)


MODE_FILE = Path("data") / ".last_mode"


def clear_data_if_mode_changed(mode):
    """Sample and real data must never mix in Kafka or the tables, so clear them when the mode changes."""
    MODE_FILE.parent.mkdir(exist_ok=True)
    previous = MODE_FILE.read_text().strip() if MODE_FILE.exists() else None
    if previous and previous != mode:
        print(f"Last run was '{previous}', this one is '{mode}'. Clearing stored data so they do not mix.")
        print("(Downloaded files in the data folder are kept.)")
        compose("--profile", "airflow", "down", "--volumes")
    MODE_FILE.write_text(mode)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sample", action="store_true")
    parser.add_argument("--airflow", action="store_true")
    parser.add_argument("--stop", action="store_true")
    parser.add_argument("--reset", action="store_true")
    args = parser.parse_args()

    if not shutil.which("docker") or subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        sys.exit("Docker is not running. Install and start Docker Desktop, then try again.")

    if args.reset:
        compose("--profile", "airflow", "down", "--volumes")
        MODE_FILE.unlink(missing_ok=True)
        return
    if args.stop:
        compose("--profile", "airflow", "down")
        return

    if args.sample and args.airflow:
        sys.exit("Use --sample without --airflow")
    sample = ["-e", "SAMPLE=1"] if args.sample else []
    clear_data_if_mode_changed("sample" if args.sample else "real")
    compose("build", "pipeline")
    compose("up", "-d", "--wait", "kafka", "postgres", "s3", "trino")
    if args.airflow:
        compose("--profile", "airflow", "up", "-d", "--wait", "airflow")
        compose("exec", "airflow", "/opt/airflow-venv/bin/airflow", "dags", "unpause", "fraud_data_platform")
        time.sleep(5)
        compose("exec", "airflow", "/opt/airflow-venv/bin/airflow", "dags", "trigger", "fraud_data_platform")
        print("\nPipeline triggered. Watch it at http://localhost:8081")
        return
    compose("run", "--rm", *sample, "pipeline", "python", "-m", "jobs.orchestrate")
    print("\nTrino is at http://localhost:8080 (any user name).")
    print("When you finish:  python run.py --stop")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(f"A Docker command failed (exit code {error.returncode}). Read the messages above.")
