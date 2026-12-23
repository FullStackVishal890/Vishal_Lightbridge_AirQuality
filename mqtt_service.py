"""MQTT client service for on-demand data publishing and PLC control commands."""

import json
import os
from typing import Any, Optional
import paho.mqtt.client as mqtt

import gvl
from logger_setup import RateLimitedLogger, get_logger
import plc

_logger = get_logger("mqtt")
_rate_logger = RateLimitedLogger(cooldown_seconds=300.0)

_is_connected = False
_tls_configured = False
_loop_started = False


def _create_mqtt_client() -> mqtt.Client:
    """Create a paho-mqtt Client compatible with both paho-mqtt 1.x and 2.x."""
    client_id = f"lightbridge-air-quality-{os.getpid()}"
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    return mqtt.Client(client_id=client_id)


def handle_message(topic: str, payload: str) -> None:
    """Dispatch incoming MQTT command messages safely."""
    try:
        clean_payload = payload.strip()
        if topic == "lightbridgeAirQuality-ask":
            _logger.info("Received on-demand data request from MQTT client.")
            if clean_payload == "send-data":
                gvl.sendMqttData = True

        elif topic == "octopus-fan-command":
            normalized = clean_payload.replace("'", '"')
            obj = json.loads(normalized)
            gvl.fan_mode = obj["mode"]
            if gvl.fan_mode == 1:
                plc.toggle_fan(obj["command"])

        elif topic == "quantumPeripheralLightsCommand":
            if clean_payload == "setLightingManual":
                plc.setLightingAuto(False)
            elif clean_payload == "setLightingAuto":
                plc.setLightingAuto(True)
            elif clean_payload == "group15On":
                plc.startLightGroup(15)
            elif clean_payload == "group15Off":
                plc.stopLightGroup(15)
            elif clean_payload == "group16On":
                plc.startLightGroup(16)
            elif clean_payload == "group16Off":
                plc.stopLightGroup(16)
            elif clean_payload == "group17On":
                plc.startLightGroup(17)
            elif clean_payload == "group17Off":
                plc.stopLightGroup(17)
    except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
        _rate_logger.error(
            _logger,
            f"bad_payload:{topic}",
            f"Invalid MQTT payload on '{topic}': {exc}",
        )
    except Exception as exc:
        _rate_logger.error(
            _logger,
            f"handle:{topic}",
            f"Error handling MQTT message on '{topic}': {exc}",
        )


def _is_rc_success(rc: Any) -> bool:
    """Check MQTT return/reason code for success across paho-mqtt 1.x and 2.x."""
    if hasattr(rc, "is_failure"):
        return not bool(rc.is_failure)
    return rc == 0


def on_connect(
    client: Any, userdata: Any, flags: Any, rc: Any, properties: Any = None
) -> None:
    """Subscribe to command topics on successful broker connection."""
    global _is_connected
    if _is_rc_success(rc):
        _is_connected = True
        _rate_logger.clear(_logger, "mqtt_connect", recovery_message="MQTT connected.")
        client.subscribe("lightbridgeAirQuality-ask", 1)
        client.subscribe("quantumPeripheralLightsCommand", 1)
        client.subscribe("octopus-fan-command", 1)
    else:
        _is_connected = False
        _rate_logger.error(
            _logger,
            "mqtt_connect",
            f"MQTT connection refused with rc={rc}",
        )


def on_disconnect(
    client: Any,
    userdata: Any,
    disconnect_flags_or_rc: Any,
    rc: Any = None,
    properties: Any = None,
) -> None:
    """Track unexpected MQTT disconnects without blocking the network thread."""
    global _is_connected
    _is_connected = False
    reason = rc if rc is not None else disconnect_flags_or_rc
    if not _is_rc_success(reason):
        _rate_logger.error(
            _logger,
            "mqtt_disconnect",
            f"Unexpected MQTT disconnect (rc={reason}); paho loop will auto-reconnect.",
        )


def on_message(client: Any, obj: Any, msg: Any) -> None:
    """Decode incoming MQTT payload and pass to handle_message()."""
    try:
        payload = msg.payload.decode("utf-8", errors="replace")
        handle_message(msg.topic, payload)
    except Exception as exc:
        _rate_logger.error(
            _logger,
            "mqtt_on_message",
            f"Failed to process incoming MQTT message: {exc}",
        )


def on_publish(
    client: Any, obj: Any, mid: int, reason_code: Any = None, properties: Any = None
) -> None:
    """Handle publish acknowledgement."""
    pass


def on_subscribe(
    client: Any, obj: Any, mid: int, granted_qos: Any, properties: Any = None
) -> None:
    """Log topic subscription confirmation."""
    _logger.info(f"MQTT subscribed (mid={mid}, qos={granted_qos})")


mqttc = _create_mqtt_client()
mqttc.on_message = on_message
mqttc.on_connect = on_connect
mqttc.on_disconnect = on_disconnect
mqttc.on_publish = on_publish
mqttc.on_subscribe = on_subscribe


def _configure_client_security() -> None:
    """Configure credentials and TLS BEFORE connect() is called."""
    global _tls_configured
    details = gvl.mqtt_broker_details
    mqttc.username_pw_set(details["user"], details["pass"])

    use_tls = bool(details.get("use_tls")) or int(details.get("port", 1883)) == 8883
    if use_tls and not _tls_configured:
        mqttc.tls_set()
        _tls_configured = True


def connect() -> bool:
    """Attempt non-blocking MQTT connection so local PLC/SQLite never stalls on internet loss."""
    global _loop_started
    details = gvl.mqtt_broker_details
    host = details["server_url"]
    port = int(details["port"])

    try:
        _configure_client_security()
        mqttc.reconnect_delay_set(min_delay=5, max_delay=60)
        mqttc.connect_async(host, port, keepalive=60)
        if not _loop_started:
            mqttc.loop_start()
            _loop_started = True
        _logger.info(f"MQTT connect initiated to {host}:{port}")
        return True
    except Exception as exc:
        _rate_logger.error(
            _logger,
            "mqtt_connect",
            f"Unable to connect to MQTT broker {host}:{port}: {exc}",
        )
        return False


def ensure_connected() -> bool:
    """Ensure MQTT client is connected or auto-reconnecting via background loop."""
    if _is_connected:
        return True
    if _loop_started:
        return False
    return connect()


def subscribe(topic: str, qos: int = 1) -> None:
    """Subscribe to an MQTT topic."""
    try:
        mqttc.subscribe(topic, qos)
    except Exception as exc:
        _rate_logger.error(_logger, f"sub:{topic}", f"MQTT subscribe failed: {exc}")


def publish(topic: str, message: str, qos: int = 1) -> bool:
    """Publish a message to an MQTT topic safely."""
    if not _is_connected:
        _rate_logger.error(
            _logger,
            f"pub:{topic}",
            f"MQTT publish skipped on '{topic}': broker not connected.",
        )
        return False
    try:
        info = mqttc.publish(topic, message, qos=qos)
        return info.rc == mqtt.MQTT_ERR_SUCCESS
    except Exception as exc:
        _rate_logger.error(
            _logger,
            f"pub:{topic}",
            f"MQTT publish failed on '{topic}': {exc}",
        )
        return False


def disconnect() -> None:
    """Cleanly stop MQTT loop and disconnect."""
    global _loop_started, _is_connected
    try:
        if _loop_started:
            mqttc.loop_stop()
            _loop_started = False
        mqttc.disconnect()
        _is_connected = False
    except Exception:
        pass
