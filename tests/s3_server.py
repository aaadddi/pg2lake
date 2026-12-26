"""A folder on the disposable S3 server of the tests (PG2LAKE_TEST_S3), or in a real bucket."""

import os
import uuid
from urllib.parse import unquote, urlparse

URL = os.environ.get("PG2LAKE_TEST_S3", "")


def s3_folder(monkeypatch) -> str:
    """A new, empty folder, with the login in the environment. In a real bucket (s3://...) the login is the one the tests
    were started with, and the folder is left there."""
    if URL.startswith("s3://"):
        return f"{URL.rstrip('/')}/{uuid.uuid4().hex[:10]}/my lake"
    from pyarrow.fs import S3FileSystem

    u, bucket = urlparse(URL), "pg2lake-tests"          # one for all: SeaweedFS has room for only a few buckets
    key, secret = unquote(u.username), unquote(u.password)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", key)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", secret)
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", f"{u.scheme}://{u.hostname}:{u.port}")
    S3FileSystem(access_key=key, secret_key=secret, scheme=u.scheme, region="us-east-1",
                 endpoint_override=f"{u.hostname}:{u.port}", allow_bucket_creation=True).create_dir(bucket)
    return f"s3://{bucket}/{uuid.uuid4().hex[:10]}/my lake"
