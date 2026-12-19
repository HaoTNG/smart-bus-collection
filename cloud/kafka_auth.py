"""Authentication helpers for Google Cloud Managed Service for Apache Kafka."""

from google.auth import default
from google.auth.credentials import Credentials
from google.auth.transport.requests import Request

OAUTH_SCOPE = "https://www.googleapis.com/auth/cloud-platform"


def make_oauth_callback(credentials: Credentials):
    """Return a librdkafka callback that refreshes ADC tokens when required."""
    def oauth_callback(_config):
        if not credentials.valid:
            credentials.refresh(Request())

        if not credentials.token or not credentials.expiry:
            raise RuntimeError("Google ADC did not provide a usable Kafka OAuth token")

        return credentials.token, credentials.expiry.timestamp()

    return oauth_callback


def confluent_kafka_auth_options(auth_mode: str, credentials=None) -> dict:
    if auth_mode == "none":
        return {}
    if auth_mode != "oauth":
        raise ValueError("Kafka auth mode must be 'none' or 'oauth'")

    if credentials is None:
        credentials, _ = default(scopes=[OAUTH_SCOPE])

    return {
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "OAUTHBEARER",
        "oauth_cb": make_oauth_callback(credentials),
    }


def spark_kafka_auth_options(auth_mode: str) -> dict:
    if auth_mode == "none":
        return {}
    if auth_mode != "oauth":
        raise ValueError("Kafka auth mode must be 'none' or 'oauth'")

    return {
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "OAUTHBEARER",
        "kafka.sasl.login.callback.handler.class": (
            "com.google.cloud.hosted.kafka.auth.GcpLoginCallbackHandler"
        ),
        "kafka.sasl.jaas.config": (
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;"
        ),
    }
