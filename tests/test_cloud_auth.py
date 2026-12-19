import unittest
from datetime import datetime, timedelta, timezone

from cloud.kafka_auth import (
    confluent_kafka_auth_options,
    make_oauth_callback,
    spark_kafka_auth_options,
)


class FakeCredentials:
    def __init__(self):
        self.valid = False
        self.token = None
        self.expiry = None
        self.refresh_count = 0

    def refresh(self, _request):
        self.refresh_count += 1
        self.token = "test-token"
        self.expiry = datetime.now(timezone.utc) + timedelta(minutes=45)
        self.valid = True


class KafkaAuthTests(unittest.TestCase):
    def test_oauth_callback_refreshes_adc_credentials(self):
        credentials = FakeCredentials()
        token, expiry = make_oauth_callback(credentials)(None)

        self.assertEqual(token, "test-token")
        self.assertGreater(expiry, datetime.now(timezone.utc).timestamp())
        self.assertEqual(credentials.refresh_count, 1)

    def test_kafka_auth_modes_keep_local_plaintext_default(self):
        self.assertEqual(confluent_kafka_auth_options("none"), {})
        self.assertEqual(
            spark_kafka_auth_options("oauth")["kafka.security.protocol"],
            "SASL_SSL",
        )
        with self.assertRaises(ValueError):
            confluent_kafka_auth_options("invalid")


if __name__ == "__main__":
    unittest.main()
