"""Authenticated Cloud Run webhook for bounded Managed Kafka capacity scale-up."""

import base64
import binascii
import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import requests
from flask import Flask, jsonify, request
from google.auth import default
from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from google.api_core.exceptions import GoogleAPIError, NotFound, PreconditionFailed
from google.cloud import storage

OAUTH_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
API_ROOT = "https://managedkafka.googleapis.com/v1"

app = Flask(__name__)


def decode_pubsub_alert(payload):
    try:
        encoded = payload["message"]["data"]
        decoded = base64.b64decode(encoded, validate=True)
        alert = json.loads(decoded)
    except (KeyError, TypeError, ValueError, binascii.Error) as exc:
        raise ValueError("Request must contain a valid Pub/Sub Monitoring alert") from exc

    if not isinstance(alert, dict):
        raise ValueError("Monitoring alert payload must be a JSON object")
    incident = alert.get("incident")
    if not isinstance(incident, dict):
        raise ValueError("Monitoring alert is missing its incident")
    return incident


def decide_scale_up(
    incident,
    current_vcpus,
    max_vcpus,
    expected_policy,
    last_scaled_at=None,
    cooldown_seconds=900,
    now=None,
    min_vcpus=3,
):
    if incident.get("state") != "open":
        return None, "incident is not open"
    if incident.get("policy_name") != expected_policy:
        return None, "alert policy does not match the Kafka scale-up policy"
    incident_id = incident.get("incident_id")
    if not incident_id:
        return None, "incident has no idempotency ID"
    if current_vcpus < min_vcpus:
        return None, "Kafka capacity is below the configured minimum"
    if current_vcpus >= max_vcpus:
        return None, "Kafka capacity is already at the configured maximum"

    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    if last_scaled_at:
        previous = datetime.fromisoformat(last_scaled_at.replace("Z", "+00:00"))
        if previous.tzinfo is None:
            previous = previous.replace(tzinfo=timezone.utc)
        if now - previous.astimezone(timezone.utc) < timedelta(seconds=cooldown_seconds):
            return None, "Kafka scale-up cooldown is active"

    return max_vcpus, "scale-up alert accepted"


def _cluster_url(project, location, cluster):
    return "{}/projects/{}/locations/{}/clusters/{}".format(
        API_ROOT, quote(project, safe=""), quote(location, safe=""), quote(cluster, safe="")
    )


def _authorized_session():
    credentials, _ = default(scopes=[OAUTH_SCOPE])
    return AuthorizedSession(credentials)


def _get_capacity(session, config):
    response = session.get(
        _cluster_url(config["project"], config["location"], config["cluster"]),
        timeout=20,
    )
    response.raise_for_status()
    body = response.json()
    return int(body["capacityConfig"]["vcpuCount"])


def _update_capacity(session, config, target_vcpus, request_id):
    memory_bytes = target_vcpus * config["memory_gib_per_vcpu"] * (1024 ** 3)
    response = session.patch(
        _cluster_url(config["project"], config["location"], config["cluster"]),
        params={
            "updateMask": "capacityConfig.vcpuCount,capacityConfig.memoryBytes",
            "requestId": request_id,
        },
        json={"capacityConfig": {
            "vcpuCount": str(target_vcpus),
            "memoryBytes": str(memory_bytes),
        }},
        timeout=30,
    )
    response.raise_for_status()
    return response.json().get("name")


def _load_state(config):
    blob = storage.Client().bucket(config["state_bucket"]).blob(config["state_object"])
    try:
        blob.reload()
    except NotFound:
        return {}, 0
    return json.loads(blob.download_as_text()), int(blob.generation)


def _save_state(config, state, generation):
    blob = storage.Client().bucket(config["state_bucket"]).blob(config["state_object"])
    blob.upload_from_string(
        json.dumps(state),
        content_type="application/json",
        if_generation_match=generation,
    )


def _configuration():
    required = ("PROJECT_ID", "KAFKA_LOCATION", "KAFKA_CLUSTER",
                "KAFKA_SCALE_UP_POLICY", "AUTOSCALER_STATE_BUCKET")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        raise ValueError("Missing required environment variables: {}".format(", ".join(missing)))

    try:
        min_vcpus = int(os.environ.get("KAFKA_MIN_VCPUS", "3"))
        max_vcpus = int(os.environ.get("KAFKA_MAX_VCPUS", "6"))
        memory_gib = int(os.environ.get("KAFKA_MEMORY_GIB_PER_VCPU", "4"))
        cooldown = int(os.environ.get("AUTOSCALER_COOLDOWN_SECONDS", "900"))
    except ValueError as exc:
        raise ValueError("Kafka autoscaler numeric settings must be integers") from exc
    if (min_vcpus < 3 or max_vcpus < min_vcpus or max_vcpus > 6
            or memory_gib < 1 or memory_gib > 8 or cooldown < 0):
        raise ValueError("Invalid Kafka autoscaler capacity bounds")

    return {
        "project": os.environ["PROJECT_ID"],
        "location": os.environ["KAFKA_LOCATION"],
        "cluster": os.environ["KAFKA_CLUSTER"],
        "policy": os.environ["KAFKA_SCALE_UP_POLICY"],
        "state_bucket": os.environ["AUTOSCALER_STATE_BUCKET"],
        "state_object": os.environ.get("AUTOSCALER_STATE_OBJECT", "autoscaler/kafka-state.json"),
        "min_vcpus": min_vcpus,
        "max_vcpus": max_vcpus,
        "memory_gib_per_vcpu": memory_gib,
        "cooldown_seconds": cooldown,
        "dry_run": os.environ.get("AUTOSCALER_DRY_RUN", "true").lower() == "true",
        "enabled": os.environ.get("AUTOSCALER_ENABLED", "false").lower() == "true",
    }


@app.get("/health")
def health():
    return jsonify({"status": "ok"})


@app.post("/scale")
def scale():
    try:
        config = _configuration()
        incident = decode_pubsub_alert(request.get_json(force=True))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    if incident.get("state") != "open":
        return jsonify({"action": "ignored", "reason": "incident is not open"}), 200

    try:
        session = _authorized_session()
        current_vcpus = _get_capacity(session, config)
        state, generation = ({}, 0)
        if config["enabled"] and not config["dry_run"]:
            state, generation = _load_state(config)

        incident_id = incident.get("incident_id")
        if incident_id and incident_id == state.get("last_incident_id"):
            return jsonify({"action": "ignored", "reason": "duplicate incident"}), 200

        target, reason = decide_scale_up(
            incident=incident,
            current_vcpus=current_vcpus,
            max_vcpus=config["max_vcpus"],
            expected_policy=config["policy"],
            last_scaled_at=state.get("last_scaled_at"),
            cooldown_seconds=config["cooldown_seconds"],
            min_vcpus=config["min_vcpus"],
        )
        if target is None:
            return jsonify({"action": "ignored", "reason": reason}), 200

        if config["dry_run"] or not config["enabled"]:
            return jsonify({
                "action": "dry-run",
                "current_vcpus": current_vcpus,
                "target_vcpus": target,
                "reason": reason,
            }), 200

        request_id = str(uuid.uuid5(uuid.NAMESPACE_URL, incident["incident_id"]))
        operation = _update_capacity(session, config, target, request_id)
        state.update({
            "last_incident_id": incident["incident_id"],
            "last_scaled_at": datetime.now(timezone.utc).isoformat(),
            "target_vcpus": target,
        })
        _save_state(config, state, generation)
        return jsonify({
            "action": "scale-requested",
            "current_vcpus": current_vcpus,
            "target_vcpus": target,
            "operation": operation,
        }), 202
    except PreconditionFailed:
        return jsonify({"error": "Concurrent scale event; retry after reading state"}), 409
    except (GoogleAPIError, GoogleAuthError, requests.RequestException,
            KeyError, ValueError, json.JSONDecodeError) as exc:
        app.logger.exception("Kafka scale request failed")
        return jsonify({"error": "Kafka scale request failed: {}".format(exc)}), 502


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
