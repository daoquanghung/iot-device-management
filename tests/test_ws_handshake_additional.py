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

class TestHandshakeTimeoutAndCompletion(unittest.TestCase):
    def test_timeout_retries_up_to_max_attempts(self):
        manager = ws_client.WebSocketManager(logger=MagicMock())
        manager.set_handshake_config(True, {"action": "handshake", "version": "1.0"})
        manager.handshake_timeout_seconds = 0.01
        manager.max_handshake_attempts = 3

        sent = []
        def fake_send_json(payload):
            sent.append(payload)
        manager.send_json = fake_send_json

        with patch('ws_client.threading.Timer', ImmediateTimer):
            manager.send_handshake()

        # send_handshake should have been invoked up to max_handshake_attempts
        self.assertEqual(len(sent), manager.max_handshake_attempts)

    def test_complete_handshake_cancels_timer_and_sets_state(self):
        manager = ws_client.WebSocketManager(logger=MagicMock())
        manager.set_handshake_config(True, {"action": "handshake", "version": "1.0"})

        # Replace Timer with an object we can inspect
        timer_holder = {}
        class InspectableTimer(ImmediateTimer):
            def __init__(self, interval, func):
                super().__init__(interval, func)
                timer_holder['timer'] = self

        with patch('ws_client.threading.Timer', InspectableTimer):
            # Start handshake which will create and start the timer
            manager.send_handshake()
            t = timer_holder.get('timer')
            self.assertIsNotNone(t)
            # Now complete the handshake; this should cancel the timer and set state
            manager._complete_handshake({"result": "ok"})
            self.assertTrue(manager.handshake_completed)
            self.assertEqual(manager.last_handshake_response, {"result": "ok"})
            self.assertIsNone(manager.handshake_timeout_timer)

if __name__ == '__main__':
    unittest.main()
