#include <ESP8266WiFi.h>
#include <PubSubClient.h>
#include "secrets.h"

// ESP-01S Publisher for NottMQ
// Touch a jumper from GPIO2 to GND to send GREEN {0, 255, 0}.
// Release to send RED {255, 0, 0}.
// IMPORTANT: Keep GPIO0 and GPIO2 disconnected from GND during power-on/boot!

static const uint8_t TOUCH_PIN = 2; // GPIO2 (must be HIGH at boot)
static const char* MQTT_CLIENT_ID = "nottmq-esp01s-pub";
static const char* MQTT_TOPIC = "nottmq/led";
static const unsigned long DEBOUNCE_MS = 40;

static const uint8_t COLOR_RED[3]   = {255, 0, 0};
static const uint8_t COLOR_GREEN[3] = {0, 255, 0};

WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

bool lastRawTouching = false;
bool stableTouching = false;
unsigned long lastDebounceMs = 0;

void publishState(bool touching) {
  const uint8_t* rgb = touching ? COLOR_GREEN : COLOR_RED;
  bool ok = mqtt.publish(MQTT_TOPIC, rgb, 3, true); // retained = true
  Serial.printf("[PUB] touching=%d -> RGB(%u,%u,%u) ok=%d\n",
                touching ? 1 : 0, rgb[0], rgb[1], rgb[2], ok ? 1 : 0);
}

void ensureWiFi() {
  if (WiFi.status() == WL_CONNECTED) return;

  Serial.printf("[WiFi] Connecting to %s", WIFI_SSID);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);

  while (WiFi.status() != WL_CONNECTED) {
    delay(300);
    Serial.print(".");
  }
  Serial.printf("\n[WiFi] Connected! IP=%s\n", WiFi.localIP().toString().c_str());
}

void ensureMqtt() {
  while (!mqtt.connected()) {
    ensureWiFi();
    Serial.printf("[MQTT] Connecting to %s:%d as %s...\n", BROKER_IP, BROKER_PORT, MQTT_CLIENT_ID);
    if (mqtt.connect(MQTT_CLIENT_ID)) {
      Serial.println("[MQTT] Connected!");
      publishState(stableTouching);
    } else {
      Serial.printf("[MQTT] Failed, rc=%d. Retrying in 2s...\n", mqtt.state());
      delay(2000);
    }
  }
}

void setup() {
  Serial.begin(115200);
  delay(200);
  Serial.println("\n=== NottMQ ESP-01S Publisher ===");

  pinMode(TOUCH_PIN, INPUT_PULLUP);
  stableTouching = (digitalRead(TOUCH_PIN) == LOW);
  lastRawTouching = stableTouching;

  mqtt.setServer(BROKER_IP, BROKER_PORT);
  mqtt.setKeepAlive(15);

  ensureWiFi();
  ensureMqtt();
}

void loop() {
  ensureMqtt();
  mqtt.loop();

  bool rawTouching = (digitalRead(TOUCH_PIN) == LOW);
  if (rawTouching != lastRawTouching) {
    lastRawTouching = rawTouching;
    lastDebounceMs = millis();
  }

  if ((millis() - lastDebounceMs) >= DEBOUNCE_MS && rawTouching != stableTouching) {
    stableTouching = rawTouching;
    publishState(stableTouching);
  }
}
