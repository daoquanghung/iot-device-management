import unittest
from unittest.mock import MagicMock, patch
import ws_client

class ImmediateTimer:
    def __init__(self, interval, func):
        self.func = func
        self.cancelled = False
    def start(self):
        # Call the timeout handler immediately to simulate expiration
        self.func()
    def cancel(self):
        self.cancelled = True

class NonTriggeringTimer:
    def __init__(self, interval, func):
        self.func = func
        self.cancelled = False
    def start(self):
        # don't call the timeout handler automatically
        pass
    def cancel(self):
        self.cancelled = True

class TestHandshakeTimeoutAndCompletion(unittest.TestCase):
    def test_timeout_retries_up_to_max_attempts(self):
        manager = ws_client.WebSocketManager(logger=MagicMock())
        payload = {"action": "handshake", "clientId": "test-client", "protocol_version": "1.0"}
        manager.set_handshake_config(True, payload)
        manager.handshake_timeout_seconds = 0.01
        manager.max_handshake_attempts = 3

        sent = []
        def fake_send_json(self, payload):
            sent.append(payload)

        with patch.object(ws_client.WebSocketManager, 'send_json', new=fake_send_json):
            with patch('ws_client.threading.Timer', ImmediateTimer):
                manager.send_handshake()

        # send_handshake should have been invoked up to max_handshake_attempts
        self.assertEqual(len(sent), manager.max_handshake_attempts)

    def test_complete_handshake_cancels_timer_and_sets_state(self):
        manager = ws_client.WebSocketManager(logger=MagicMock())
        payload = {"action": "handshake", "clientId": "test-client"}
        manager.set_handshake_config(True, payload)
        manager.handshake_timeout_seconds = 1

        with patch('ws_client.threading.Timer', NonTriggeringTimer):
            manager.send_handshake()
            t = manager.handshake_timeout_timer
            self.assertIsNotNone(t)
            manager._complete_handshake({"result": "ok"})
            self.assertTrue(manager.handshake_completed)
            self.assertEqual(manager.last_handshake_response, {"result": "ok"})
            self.assertIsNone(manager.handshake_timeout_timer)

if __name__ == '__main__':
    unittest.main()
