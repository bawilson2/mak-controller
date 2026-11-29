import json
import logging
import os
import threading
import time
import paho.mqtt.client as mqtt

logger = logging.getLogger("mak-controller.mqtt")

MQTT_HOST = os.environ.get("MQTT_HOST", "").strip()
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_USER = os.environ.get("MQTT_USER", "").strip()
MQTT_PASS = os.environ.get("MQTT_PASS", "").strip()
MQTT_CLIENT_ID = os.environ.get("MQTT_CLIENT_ID", "mak-pellet-boss-ha")

TELEMETRY_TOPIC = os.environ.get("MQTT_TELEMETRY_TOPIC", "mak_grill/telemetry")
AVAILABILITY_TOPIC = os.environ.get("MQTT_AVAILABILITY_TOPIC", "mak_grill/status")

SENSORS = [
    ("pit_temp", "MAK Pit Temperature"),
    ("probe_1", "MAK Probe 1"),
    ("probe_2", "MAK Probe 2"),
    ("probe_3", "MAK Probe 3"),
]

DEVICE_INFO = {
    "identifiers": ["mak_pellet_boss_grill"],
    "name": "MAK Pellet Grill",
    "manufacturer": "MAK Grills",
    "model": "Pellet Boss",
}

_client = None
_client_lock = threading.Lock()
_connected = False
_discovery_published = False


def _publish_discovery(client):
    global _discovery_published
    for sensor_id, friendly_name in SENSORS:
        config_topic = f"homeassistant/sensor/mak_grill/{sensor_id}/config"
        payload = {
            "name": friendly_name,
            "unique_id": f"mak_grill_{sensor_id}",
            "state_topic": TELEMETRY_TOPIC,
            "availability_topic": AVAILABILITY_TOPIC,
            "payload_available": "online",
            "payload_not_available": "offline",
            "value_template": f"{{{{ value_json.{sensor_id} }}}}",
            "device_class": "temperature",
            "state_class": "measurement",
            "unit_of_measurement": "°F",
            "device": DEVICE_INFO,
        }
        info = client.publish(config_topic, json.dumps(payload), qos=1, retain=True)
        info.wait_for_publish(timeout=5)
    _discovery_published = True
    logger.info("Published Home Assistant MQTT discovery configs for %d sensors", len(SENSORS))


def _on_connect(client, userdata, flags, reason_code, properties=None):
    global _connected
    if reason_code == 0 or getattr(reason_code, "is_failure", False) is False:
        _connected = True
        logger.info("Connected to MQTT broker at %s:%s", MQTT_HOST, MQTT_PORT)
        client.publish(AVAILABILITY_TOPIC, "online", qos=1, retain=True)
        _publish_discovery(client)
    else:
        _connected = False
        logger.error("MQTT connection failed with reason code: %s", reason_code)


def _on_disconnect(client, userdata, disconnect_flags, reason_code, properties=None):
    global _connected
    _connected = False
    logger.warning("Disconnected from MQTT broker (reason: %s)", reason_code)


def init_mqtt():
    global _client
    if not MQTT_HOST:
        logger.info("MQTT_HOST not set; Home Assistant MQTT integration disabled")
        return False

    with _client_lock:
        if _client is not None:
            return True

        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=MQTT_CLIENT_ID,
        )

        if MQTT_USER:
            client.username_pw_set(MQTT_USER, MQTT_PASS)

        client.will_set(AVAILABILITY_TOPIC, payload="offline", qos=1, retain=True)
        client.on_connect = _on_connect
        client.on_disconnect = _on_disconnect
        client.reconnect_delay_set(min_delay=2, max_delay=30)

        try:
            client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
            client.loop_start()
            _client = client
            logger.info("Started MQTT background loop targeting %s:%s", MQTT_HOST, MQTT_PORT)
            return True
        except Exception as exc:
            logger.error("Failed to initialize MQTT client: %s", exc)
            return False


def publish_grill_telemetry(pit_temp, probe1, probe2, probe3):
    if _client is None or not _connected:
        return

    payload = {
        "pit_temp": pit_temp,
        "probe_1": probe1,
        "probe_2": probe2,
        "probe_3": probe3,
    }
    result = _client.publish(TELEMETRY_TOPIC, json.dumps(payload), qos=0, retain=False)
    if result.rc != mqtt.MQTT_ERR_SUCCESS:
        logger.debug("Failed to publish grill telemetry to MQTT (rc=%s)", result.rc)


def publish_grill_offline():
    if _client is None or not _connected:
        return

    payload = {
        "pit_temp": None,
        "probe_1": None,
        "probe_2": None,
        "probe_3": None,
    }
    _client.publish(TELEMETRY_TOPIC, json.dumps(payload), qos=0, retain=False)


def shutdown_mqtt():
    global _client, _connected
    with _client_lock:
        if _client is not None:
            try:
                if _connected:
                    _client.publish(AVAILABILITY_TOPIC, "offline", qos=1, retain=True).wait_for_publish(timeout=2)
                _client.loop_stop()
                _client.disconnect()
            except Exception as exc:
                logger.debug("Error during MQTT shutdown: %s", exc)
            finally:
                _client = None
                _connected = False