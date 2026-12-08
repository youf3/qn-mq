import asyncio
import datetime
import ipaddress
import json
import ssl
from unittest.mock import AsyncMock, MagicMock, patch

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from quantnet_mq.gmqtt.mqttclient import MQTTClient
from quantnet_mq.msgclient import MsgClient
from quantnet_mq.msgserver import MsgServer
from quantnet_mq.rpcclient import RPCClient
from quantnet_mq.rpcserver import RPCServer


def _write_test_ca(tmp_path):
    key = ec.generate_private_key(ec.SECP256R1())
    subject = issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "qncp-test-ca")])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), critical=False)
        .sign(key, hashes.SHA256())
    )
    ca_path = tmp_path / "ca.crt"
    ca_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return ca_path


def test_configure_tls_with_ca_and_insecure(tmp_path):
    ca_path = _write_test_ca(tmp_path)
    client = MQTTClient("tls-test-client")

    ctx = client.configure_tls(ca_certs=str(ca_path))
    assert isinstance(ctx, ssl.SSLContext)
    assert client._ssl_ctx is ctx
    assert ctx.verify_mode == ssl.CERT_REQUIRED

    insecure_ctx = client.configure_tls(ca_certs=str(ca_path), tls_insecure=True)
    assert insecure_ctx.check_hostname is False
    assert insecure_ctx.verify_mode == ssl.CERT_NONE


def test_conditional_auth_and_tls_wiring(tmp_path):
    ca_path = _write_test_ca(tmp_path)

    async def _run():
        for cls, extra in (
            (MsgClient, {"cid": "mc1"}),
            (MsgServer, {"cid": "ms1"}),
            (RPCClient, {"cid": "rc1"}),
            (RPCServer, {"cid": "rs1"}),
        ):
            mock_mqtt = MagicMock()
            mock_mqtt.connect = AsyncMock()
            mock_mqtt.configure_tls = MagicMock(return_value="mock-ssl-ctx")

            with patch("quantnet_mq.msgclient.MQTTClient", return_value=mock_mqtt), \
                 patch("quantnet_mq.msgserver.MQTTClient", return_value=mock_mqtt), \
                 patch("quantnet_mq.rpcclient.MQTTClient", return_value=mock_mqtt), \
                 patch("quantnet_mq.rpcserver.MQTTClient", return_value=mock_mqtt):
                obj = cls(**extra, host="127.0.0.1", port="8883")
                await obj.start()
                mock_mqtt.set_auth_credentials.assert_not_called()
                mock_mqtt.configure_tls.assert_not_called()
                mock_mqtt.connect.assert_awaited_once_with(host="127.0.0.1", port=8883, ssl=False)

                mock_mqtt.reset_mock()
                obj_auth = cls(
                    **extra,
                    host="127.0.0.1",
                    port=8883,
                    username="qncp-api",
                    password="secret",
                    tls=True,
                    ca_certs=str(ca_path),
                )
                await obj_auth.start()
                mock_mqtt.set_auth_credentials.assert_called_once_with("qncp-api", "secret")
                mock_mqtt.configure_tls.assert_called_once_with(
                    ca_certs=str(ca_path),
                    certfile=None,
                    keyfile=None,
                    tls_insecure=False,
                )
                mock_mqtt.connect.assert_awaited_once_with(host="127.0.0.1", port=8883, ssl="mock-ssl-ctx")

    asyncio.run(_run())


def test_msgserver_plus_and_hash_wildcard_routing():
    received = []
    legacy_received = []

    async def _two_arg_cb(payload_str, topic):
        received.append((topic, json.loads(payload_str)))

    async def _legacy_cb(payload_str):
        legacy_received.append(json.loads(payload_str))

    srv = MsgServer("ws-bridge-test")
    srv.subscribe("+", _two_arg_cb)
    srv.subscribe("exact-topic", _legacy_cb)

    async def _run():
        dummy_client = MQTTClient("dummy")
        await srv.on_message(dummy_client, "monitor", b'{"eventType": "agentHeartbeat"}', 1, {})
        await srv.on_message(dummy_client, "experiment-42", b'{"rid": "42"}', 1, {})
        await srv.on_message(dummy_client, "rpc/qn-server", b'{"ignored": true}', 1, {})
        await srv.on_message(dummy_client, "exact-topic", b'{"exact": 1}', 1, {})

    asyncio.run(_run())

    assert [t for t, _ in received] == ["monitor", "experiment-42"]
    assert legacy_received == [{"exact": 1}]
