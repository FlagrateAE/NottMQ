#include <WiFi.h>
#include <PubSubClient.h>
#include "secrets.h"

// WeAct ESP32-C6-Mini Subscriber for NottMQ
// Onboard WS2812 RGB LED is on GPIO8.
// Subscribes to "nottmq/led" expecting 3-byte RGB payload {R, G, B}.
// Status colors before first message:
//   Blue   = Connecting to Wi-Fi
//   Yellow = Connecting to NottMQ broker
//   Red    = Connected & idle (not touching)

static const uint8_t RGB_LED_PIN = 8;
static const uint8_t LED_MAX_BRIGHTNESS = 48; // 0..255
static const char* MQTT_CLIENT_ID = "nottmq-esp32c6-sub";
static const char* MQTT_TOPIC = "nottmq/led";

WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

void setLed(uint8_t r, uint8_t g, uint8_t b) {
  uint8_t sr = (uint16_t)r * LED_MAX_BRIGHTNESS / 255;
  uint8_t sg = (uint16_t)g * LED_MAX_BRIGHTNESS / 255;
  uint8_t sb = (uint16_t)b * LED_MAX_BRIGHTNESS / 255;
  rgbLedWrite(RGB_LED_PIN, sr, sg, sb);
}

void onMqttMessage(char* topic, byte* payload, unsigned int length) {
  if (length >= 3) {
    uint8_t r = payload[0];
    uint8_t g = payload[1];
    uint8_t b = payload[2];
    setLed(r, g, b);
    if (Serial.availableForWrite() >= 48) {
      Serial.printf("[LED] %s -> RGB(%u, %u, %u)\n", topic, r, g, b);
    }
  }
}

void ensureWiFi() {
  if (WiFi.status() == WL_CONNECTED) return;

  setLed(0, 0, 255); // Blue = connecting Wi-Fi
  Serial.printf("[WiFi] Connecting to %s", WIFI_SSID);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);

  unsigned long startMs = millis();
  while (WiFi.status() != WL_CONNECTED) {
    delay(250);
    Serial.print(".");
    if (millis() - startMs > 10000) {
      Serial.println("\n[WiFi] Retry...");
      WiFi.disconnect(true);
      delay(200);
      WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
      startMs = millis();
    }
  }
  WiFi.setSleep(false); // Disable modem sleep after connect for instant MQTT RX
  Serial.printf("\n[WiFi] Connected! IP=%s\n", WiFi.localIP().toString().c_str());
}

void ensureMqtt() {
  while (!mqtt.connected()) {
    ensureWiFi();
    setLed(255, 180, 0); // Yellow = connecting MQTT
    Serial.printf("[MQTT] Connecting to %s:%d as %s...\n", BROKER_IP, BROKER_PORT, MQTT_CLIENT_ID);
    if (mqtt.connect(MQTT_CLIENT_ID)) {
      wifiClient.setNoDelay(true);
      Serial.println("[MQTT] Connected! Subscribing...");
      mqtt.subscribe(MQTT_TOPIC, 1); // QoS 1
      setLed(255, 0, 0); // Red = connected & default idle
    } else {
      Serial.printf("[MQTT] Failed, rc=%d. Retrying in 2s...\n", mqtt.state());
      delay(2000);
    }
  }
}

void setup() {
  Serial.begin(115200);
  Serial.setTxTimeoutMs(0); // Never block when USB Serial Monitor is closed!
  delay(200);
  Serial.println("\n=== NottMQ WeAct ESP32-C6-Mini Subscriber ===");

  setLed(0, 0, 255);
  mqtt.setServer(BROKER_IP, BROKER_PORT);
  mqtt.setKeepAlive(15);
  mqtt.setCallback(onMqttMessage);

  ensureWiFi();
  ensureMqtt();
}

void loop() {
  ensureMqtt();
  mqtt.loop();
}
