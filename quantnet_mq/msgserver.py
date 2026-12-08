import asyncio
import inspect
import logging
import uuid
import json
import uvloop
from typing import Callable
from .gmqtt.mqttclient import MQTTClient


logger = logging.getLogger(__name__)

asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())


class TopicHandler:
    def __init__(self, topic, cb):
        self._topic = topic
        self._cb = cb

    @property
    def topic(self):
        return self._topic

    @property
    def cb(self):
        return self._cb


class MsgServer:
    def __init__(self, cid=None, **kwargs):
        self._cid = cid or uuid.uuid4().hex
        self._topic_handlers = {}

        self._mqtt_client_username = kwargs.get("username", "")
        self._mqtt_client_password = kwargs.get("password", "")
        self._mqtt_broker_host = kwargs.get("host", "127.0.0.1")
        self._mqtt_broker_port = int(kwargs.get("port", 1883))
        self._mqtt_tls = bool(kwargs.get("tls", False))
        self._mqtt_ca_certs = kwargs.get("ca_certs") or None
        self._mqtt_certfile = kwargs.get("certfile") or None
        self._mqtt_keyfile = kwargs.get("keyfile") or None
        self._mqtt_tls_insecure = bool(kwargs.get("tls_insecure", False))
        self._mqttclient = None

    def on_connect(self, client, flags, rc, properties):
        logger.info("Connected: %s", self._cid)
        if self._mqttclient:
            for h in self._topic_handlers.values():
                self._mqttclient.subscribe(h.topic, 2)

    @staticmethod
    def _accepts_topic(cb_func: Callable) -> bool:
        params = inspect.signature(cb_func).parameters.values()
        positional = [
            p for p in params
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        return len(positional) >= 2 or any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)

    def _resolve_handler(self, client, topic: str):
        if topic in self._topic_handlers:
            return self._topic_handlers[topic]
        wildcard = client.topic_wildcard(topic)
        if wildcard in self._topic_handlers:
            return self._topic_handlers[wildcard]
        if "/" not in topic and "+" in self._topic_handlers:
            return self._topic_handlers["+"]
        if "#" in self._topic_handlers:
            return self._topic_handlers["#"]
        return None

    async def on_message(self, client, topic, payload, qos, properties):
        jsonString = json.dumps(json.loads(payload), indent=4, sort_keys=False)
        logger.debug("RECV MSG: %s", jsonString)

        handler = self._resolve_handler(client, topic)
        if handler is not None:
            jsonString = payload.decode("utf-8") if isinstance(payload, (bytes, bytearray)) else str(payload)
            cb_func = handler.cb
            if cb_func:
                if self._accepts_topic(cb_func):
                    await cb_func(jsonString, topic)
                else:
                    await cb_func(jsonString)
        else:
            logger.warning("unknown topic: %s", topic)

    def on_disconnect(self, client, packet, exc=None):
        logger.info("Disconnected")

    def on_subscribe(self, client, mid, qos, properties):
        subs = next((sub for sub in client.subscriptions if sub.mid == mid), None)
        logger.info("Subscribed: %s", subs.topic)

    async def _start_mqttclient(self):
        """
        start the mqtt client
        """
        self._mqttclient = MQTTClient(self._cid)

        self._mqttclient.on_connect = self.on_connect
        self._mqttclient.on_message = self.on_message
        self._mqttclient.on_disconnect = self.on_disconnect
        self._mqttclient.on_subscribe = self.on_subscribe
        if self._mqtt_client_username:
            self._mqttclient.set_auth_credentials(self._mqtt_client_username, self._mqtt_client_password)
        ssl_ctx = False
        if self._mqtt_tls or self._mqtt_ca_certs or self._mqtt_certfile:
            ssl_ctx = self._mqttclient.configure_tls(
                ca_certs=self._mqtt_ca_certs,
                certfile=self._mqtt_certfile,
                keyfile=self._mqtt_keyfile,
                tls_insecure=self._mqtt_tls_insecure,
            )
        await self._mqttclient.connect(
            host=self._mqtt_broker_host,
            port=self._mqtt_broker_port,
            ssl=ssl_ctx,
        )

        for h in self._topic_handlers.values():
            self._mqttclient.subscribe(h.topic, 2)

    async def _stop_mqttclient(self):
        if self._mqttclient:
            try:
                await asyncio.wait_for(self._mqttclient.disconnect(), timeout=3.0)
            except asyncio.TimeoutError:
                logger.warning("MsgServer MQTT disconnect timed out after 3s")
            except Exception as exc:
                logger.warning("MsgServer MQTT disconnect error: %s", exc)

    async def start(self):
        await self._start_mqttclient()

    async def stop(self):
        await self._stop_mqttclient()

    def subscribe(self, topic: str, cb: Callable):
        if not isinstance(topic, str) or not topic.strip():
            raise TypeError("topic must be a non-empty string")

        if cb and not callable(cb):
            raise TypeError("The cb must be callable")

        self._topic_handlers[topic] = TopicHandler(topic, cb)
