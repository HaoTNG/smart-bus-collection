import base64
import json
import os
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

from cloud import kafka_autoscaler


def pubsub_payload(incident):
    encoded = base64.b64encode(json.dumps({"incident": incident}).encode()).decode()
    return {"message": {"data": encoded}}


class KafkaAutoscalerTests(unittest.TestCase):
    def setUp(self):
        self.incident = {
            "incident_id": "incident-1",
            "policy_name": "kafka-scale-up",
            "state": "open",
        }

    def test_only_matching_open_incident_scales_to_the_maximum(self):
        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        target, _ = kafka_autoscaler.decide_scale_up(
            self.incident, 3, 6, "kafka-scale-up", now=now
        )
        self.assertEqual(target, 6)

        closed = dict(self.incident, state="closed")
        target, _ = kafka_autoscaler.decide_scale_up(
            closed, 3, 6, "kafka-scale-up", now=now
        )
        self.assertIsNone(target)

        target, _ = kafka_autoscaler.decide_scale_up(
            self.incident, 6, 6, "kafka-scale-up", now=now
        )
        self.assertIsNone(target)

    def test_scale_up_obeys_policy_minimum_and_cooldown(self):
        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        target, _ = kafka_autoscaler.decide_scale_up(
            self.incident, 3, 6, "another-policy", now=now
        )
        self.assertIsNone(target)

        target, _ = kafka_autoscaler.decide_scale_up(
            self.incident, 2, 6, "kafka-scale-up", now=now
        )
        self.assertIsNone(target)

        target, _ = kafka_autoscaler.decide_scale_up(
            self.incident,
            3,
            6,
            "kafka-scale-up",
            last_scaled_at="2025-12-31T23:55:00+00:00",
            cooldown_seconds=900,
            now=now,
        )
        self.assertIsNone(target)

    def test_pubsub_dry_run_never_updates_cluster_capacity(self):
        env = {
            "PROJECT_ID": "project-123456",
            "KAFKA_LOCATION": "us-central1",
            "KAFKA_CLUSTER": "bus-kafka",
            "KAFKA_SCALE_UP_POLICY": "kafka-scale-up",
            "AUTOSCALER_STATE_BUCKET": "state-bucket",
            "AUTOSCALER_DRY_RUN": "true",
            "AUTOSCALER_ENABLED": "false",
        }
        with patch.dict(os.environ, env, clear=True), \
                patch.object(kafka_autoscaler, "_authorized_session"), \
                patch.object(kafka_autoscaler, "_get_capacity", return_value=3), \
                patch.object(kafka_autoscaler, "_update_capacity") as update:
            response = kafka_autoscaler.app.test_client().post(
                "/scale", json=pubsub_payload(self.incident)
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["action"], "dry-run")
        self.assertEqual(response.get_json()["target_vcpus"], 6)
        update.assert_not_called()

    def test_invalid_pubsub_payload_is_rejected(self):
        with self.assertRaises(ValueError):
            kafka_autoscaler.decode_pubsub_alert({"message": {"data": "not-base64"}})

    def test_capacity_update_uses_documented_mask_and_string_fields(self):
        class FakeResponse:
            def raise_for_status(self):
                pass

            def json(self):
                return {"name": "operations/op-1"}

        class FakeSession:
            def patch(self, url, **kwargs):
                self.url = url
                self.kwargs = kwargs
                return FakeResponse()

        session = FakeSession()
        config = {
            "project": "project-123456",
            "location": "us-central1",
            "cluster": "bus-kafka",
            "memory_gib_per_vcpu": 4,
        }
        operation = kafka_autoscaler._update_capacity(session, config, 6, "request-id")

        self.assertEqual(operation, "operations/op-1")
        self.assertEqual(
            session.kwargs["params"]["updateMask"],
            "capacityConfig.vcpuCount,capacityConfig.memoryBytes",
        )
        self.assertEqual(session.kwargs["json"]["capacityConfig"]["vcpuCount"], "6")
        self.assertEqual(
            session.kwargs["json"]["capacityConfig"]["memoryBytes"],
            str(24 * 1024 ** 3),
        )
        self.assertEqual(session.kwargs["params"]["requestId"], "request-id")


if __name__ == "__main__":
    unittest.main()
