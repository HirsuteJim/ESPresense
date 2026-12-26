#pragma once
// DIAG build (HirsuteJim fork, branch diag/mqtt-drops): instrumentation and runtime knobs for
// finding why nodes drop their MQTT connection while staying on Wi-Fi.
//
// Knobs (persisted in SPIFFS, set by MQTT espresense/rooms/<room>/<knob>/set, applied live
// unless noted):
//   diag_scan_window    BLE scan window, 0.625 ms units (default BLE_SCAN_WINDOW = 0x80)
//   diag_scan_interval  BLE scan interval, 0.625 ms units (default BLE_SCAN_INTERVAL = 0x80)
//   diag_coex           -1 leave IDF default, 0 prefer Wi-Fi, 1 prefer BT, 2 balance
//   diag_wifi_ps        -1 leave default, 0 none, 1 min modem, 2 max modem
//   diag_mqtt_timeout   esp-mqtt network.timeout_ms (needs restart; default 10000 like v5.0.1)
//   diag_verbose        1 = per-publish timing lines and esp-mqtt debug logging
//   diag_enqueue        1 = QoS0 non-retained publishes via the esp-mqtt outbox (non-blocking); 0 = blocking publish (default 1)
//   diag_async          1 = QoS0 non-retained publishes go to a publisher task via a bounded queue (default 1; wins over diag_enqueue)
//   diag_roam           1 = 802.11k/v on the STA connection + BTM query on low RSSI (needs restart; default 1)
//   diag_roam_rssi      dBm threshold for the BTM query (default -75)
//   diag_rediscover     seconds: re-send discovery after a reconnect only if the outage was longer (0 = always, like v5.0.1; default 120)
#include <cstddef>
#include <cstdint>
#include <string>

namespace Diag {
void Setup();        // after the network is up
void Loop();         // from loop(); periodic DIAG line + diag topic
bool Command(const std::string& command, const std::string& pay);

int scanWindow();
int scanInterval();
int mqttTimeoutMs();
bool enqueueReports();
bool asyncReports();
void onAsyncDrop();
void onAsyncSent();
int rediscoverSec();
void onEnqueueFull();
void onRediscover(bool skipped);
bool verbose();

// Hooks from mqtt.cpp
void onPublish(const char* topic, size_t len, int64_t us, int rc);
void onMqttConnected();
void onMqttDisconnected();
void onMqttError(int type, int tlsErr, int tlsStack, int sockErrno, int connRc);
void onMqttBeforeConnect();
void onAppReconnect(const char* why);
// Hook from Logger: every esp_log / Log line, to remember the last esp-mqtt error.
void noteLogFmt(const char* fmt);
}  // namespace Diag
