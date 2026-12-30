"""An S3 service for suites: `versitygw` over a directory, with one bucket."""

import os
import subprocess

from acceptance_http import free_endpoint, listening
from acceptance_process import stop, wait_until

ACCESS_KEY = "suite"
SECRET_KEY = "a-secret-of-the-suite"


class S3Service:
    def __init__(self, root, log, bucket="backups"):
        self.bucket = root / "s3" / bucket
        self.bucket.mkdir(parents=True)
        self.address = f"s3://{bucket}/cluster"
        endpoint = free_endpoint()
        self.url = f"http://{endpoint}"
        self.environment = {
            "AWS_ACCESS_KEY_ID": ACCESS_KEY,
            "AWS_SECRET_ACCESS_KEY": SECRET_KEY,
        }
        with log.open("wb") as output:
            self.process = subprocess.Popen(
                [
                    *("versitygw", "--port", endpoint),
                    *("posix", self.bucket.parent),
                ],
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.STDOUT,
                env={
                    **os.environ,
                    "ROOT_ACCESS_KEY": ACCESS_KEY,
                    "ROOT_SECRET_KEY": SECRET_KEY,
                },
            )
        wait_until(lambda: listening(endpoint), 10, description="the S3 service")

    def files(self):
        return [path for path in self.bucket.rglob("*") if path.is_file()]

    def close(self):
        stop(self.process, 10)
