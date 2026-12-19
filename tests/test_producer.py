import os
import tempfile
import unittest
from unittest.mock import patch

from producer import localize_input


class ProducerInputTests(unittest.TestCase):
    def test_gcs_input_is_downloaded_to_temporary_storage(self):
        class FakeBlob:
            def __init__(self, object_name):
                self.object_name = object_name

            def download_to_filename(self, filename):
                with open(filename, "wb") as target:
                    target.write(b"dataset")

        class FakeBucket:
            def blob(self, object_name):
                self.object_name = object_name
                return FakeBlob(object_name)

        class FakeStorageClient:
            def bucket(self, bucket_name):
                self.bucket_name = bucket_name
                self.bucket_obj = FakeBucket()
                return self.bucket_obj

        storage_client = FakeStorageClient()
        with tempfile.TemporaryDirectory() as temp_dir, \
                patch("google.cloud.storage.Client", return_value=storage_client):
            local_path = localize_input("gs://bus-data/input.csv", temp_dir)
            with open(local_path, "rb") as source:
                self.assertEqual(source.read(), b"dataset")
        self.assertEqual(storage_client.bucket_name, "bus-data")
        self.assertEqual(storage_client.bucket_obj.object_name, "input.csv")

    def test_invalid_gcs_uri_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with self.assertRaises(ValueError):
                localize_input("gs://bus-data/", temp_dir)

    def test_local_path_is_returned_unchanged(self):
        self.assertEqual(localize_input("data/input.csv", os.getcwd()), "data/input.csv")


if __name__ == "__main__":
    unittest.main()
