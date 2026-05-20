import json
import re
import threading
from typing import Callable, Optional, Dict, Any

from websocket import WebSocketApp


class WebSocketManager:
    def __init__(
        self,
        logger,
        on_message: Optional[Callable[[str], None]] = None,
        on_status_change: Optional[Callable[[bool], None]] = None,
    ) -> None:
        self.logger = logger
        self.on_message = on_message
        self.on_status_change = on_status_change
        self.ws_app = None
        self.ws_thread = None
        self.connected = False
        
        # Handshake configuration
        self.auto_handshake_enabled = False
        self.handshake_payload: Optional[Dict[str, Any]] = None
        
        # Handshake state tracking
        self.handshake_completed = False
        self.last_handshake_response: Optional[Dict[str, Any]] = None
        self.handshake_timeout_seconds = 5
        self.handshake_attempts = 0
        self.max_handshake_attempts = 3
        self.handshake_timeout_timer = None

    def set_handshake_config(
        self, 
        enabled: bool, 
        payload: Optional[Dict[str, Any]] = None
    ) -> None:
        """Configure automatic handshake on connection.
        
        Args:
            enabled: Whether to automatically send handshake after connection
            payload: The handshake message payload (action: "handshake" required)
        """
        self.auto_handshake_enabled = enabled
        if payload:
            valid = self._validate_handshake_payload(payload)
            if valid:
                self.handshake_payload = payload
                self.logger.log("Handshake configuration validated and set successfully")
            else:
                self.logger.log("Invalid handshake payload provided")
        elif enabled:
            self.logger.log("Auto-handshake enabled but no payload provided")

    def _validate_handshake_payload(self, payload: Dict[str, Any]) -> bool:
        """Validate that payload is a proper handshake message.

        Returns True when payload looks like a handshake message, False otherwise.
        """
        # Check if payload is a dictionary
        if not isinstance(payload, dict):
            return False

        # Check required action field
        if payload.get("action") != "handshake":
            return False

        # Check required clientId field
        client_id = payload.get("clientId")
        if not isinstance(client_id, str) or not client_id.strip():
            return False

        # token is optional; if present it must be a non-empty string
        token = payload.get("token")
        if token is not None:
            if not isinstance(token, str) or not token.strip():
                return False

        # protocol_version is optional; if present it must be a valid semantic version
        protocol_version = payload.get("protocol_version")
        if protocol_version is not None:
            if not isinstance(protocol_version, str) or not protocol_version.strip():
                return False
            if not self._is_valid_semantic_version(protocol_version):
                return False

        # Validate optional fields if present
        if "deviceName" in payload:
            if not isinstance(payload["deviceName"], str):
                return False

        if "metadata" in payload:
            if not isinstance(payload["metadata"], dict):
                return False

        if "features" in payload:
            if not isinstance(payload["features"], (list, dict)):
                return False

        return True
    
    def _is_valid_semantic_version(self, version_string: str) -> bool:
        """Check if string is valid semantic versioning (e.g., '1.0', '1.2.3')."""
        # Pattern: digits.digits[.digits] (e.g., 1.0 or 1.2.3)
        pattern = r'^(\d+)\.(\d+)(?:\.(\d+))?$'
        return bool(re.match(pattern, version_string))

    def send_handshake(self) -> None:
        """Send handshake message with timeout and retry logic."""
        if not self.handshake_payload:
            self.logger.log("Handshake not configured - call set_handshake_config() first")
            return
        
        # Check if we've exceeded max attempts
        if self.handshake_attempts >= self.max_handshake_attempts:
            self.logger.log(f"Handshake failed: Maximum attempts ({self.max_handshake_attempts}) reached")
            return
        
        self.handshake_attempts += 1
        self.logger.log(f"[Handshake] Initiating handshake (attempt {self.handshake_attempts}/{self.max_handshake_attempts})...")
        
        # Send the handshake payload
        self.send_json(self.handshake_payload)
        
        # Set timeout timer for handshake response
        self._start_handshake_timeout()
    
    def _start_handshake_timeout(self) -> None:
        """Start a timeout timer for handshake response."""
        # Cancel existing timer if any
        if self.handshake_timeout_timer:
            self.handshake_timeout_timer.cancel()
        
        def on_timeout():
            if not self.handshake_completed:
                self.logger.log(f"[Handshake] Timeout: No response within {self.handshake_timeout_seconds} seconds")
                # Attempt retry if under max attempts
                if self.handshake_attempts < self.max_handshake_attempts:
                    self.logger.log("[Handshake] Retrying...")
                    self.send_handshake()
        
        self.handshake_timeout_timer = threading.Timer(self.handshake_timeout_seconds, on_timeout)
        self.handshake_timeout_timer.daemon = True
        self.handshake_timeout_timer.start()
    
    def _complete_handshake(self, response: Dict[str, Any]) -> None:
        """Mark handshake as completed and store response."""
        # Cancel timeout timer
        if self.handshake_timeout_timer:
            self.handshake_timeout_timer.cancel()
            self.handshake_timeout_timer = None
        
        self.handshake_completed = True
        self.last_handshake_response = response
        self.logger.log("[Handshake] Handshake completed successfully")

    def connect(self, ws_url: str) -> None:
        if self.connected:
            self.logger.log("WebSocket is already connected.")
            return

        if not ws_url:
            self.logger.log("WebSocket URL is empty.")
            return

        # Reset handshake state for new connection
        self.handshake_completed = False
        self.handshake_attempts = 0
        self.last_handshake_response = None
        if self.handshake_timeout_timer:
            self.handshake_timeout_timer.cancel()
            self.handshake_timeout_timer = None

        self.logger.log(f"Connecting to WebSocket: {ws_url}")

        def run_ws() -> None:
            self.ws_app = WebSocketApp(
                ws_url,
                on_open=self._on_open,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close,
            )
            try:
                self.ws_app.run_forever()
            except Exception as exc:
                self.logger.log(f"WebSocket run_forever exception: {exc}")

        self.ws_thread = threading.Thread(target=run_ws, daemon=True)
        self.ws_thread.start()

    def disconnect(self) -> None:
        if self.ws_app is None:
            self.logger.log("No active WebSocket connection.")
            return

        self.logger.log("Disconnecting WebSocket...")
        try:
            self.ws_app.close()
        except Exception as exc:
            self.logger.log(f"Disconnect error: {exc}")

    def send_json(self, payload: dict) -> None:
        if not self.connected or self.ws_app is None:
            self.logger.log("Cannot send via WebSocket: not connected.")
            return

        try:
            raw_payload = json.dumps(payload)
            self.ws_app.send(raw_payload)
            self.logger.log(f"Sent WebSocket message: {raw_payload}")
        except Exception as exc:
            self.logger.log(f"WebSocket send error: {exc}")

    def _set_connected(self, value: bool) -> None:
        self.connected = value
        if self.on_status_change:
            self.on_status_change(value)

    def _on_open(self, _ws) -> None:
        self._set_connected(True)
        self.logger.log("WebSocket connected.")
        
        # Send handshake if auto-handshake is enabled
        if self.auto_handshake_enabled and self.handshake_payload:
            self.logger.log("Sending automatic handshake message...")
            self.send_handshake()

    def _on_message(self, _ws, message: str) -> None:
        # Try to parse and handle handshake responses
        try:
            msg_obj = json.loads(message)
            if msg_obj.get("action") == "handshake":
                self.logger.log(f"Handshake response received: {message}")
                self._complete_handshake(msg_obj)
                # Don't propagate handshake response to on_message handler
                return
        except (json.JSONDecodeError, AttributeError):
            pass
        
        # Propagate non-handshake messages to handler
        if self.on_message:
            self.on_message(message)
        else:
            self.logger.log(f"WebSocket received: {message}")

    def _on_error(self, _ws, error) -> None:
        self.logger.log(f"WebSocket error: {error}")

    def _on_close(self, _ws, close_status_code, close_msg) -> None:
        self._set_connected(False)
        self.logger.log(f"WebSocket closed. code={close_status_code}, message={close_msg}")
