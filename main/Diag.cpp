#include "Diag.h"

#include <cstring>

#include "ArduinoJson.h"
#include "Logger.h"
#include "Network.h"
#include "Settings.h"
#include "defaults.h"
#include "esp_coexist.h"
#include "esp_event.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "esp_wifi.h"
#include "freertos/FreeRTOS.h"
#include "globals.h"
#include "mqtt.h"
#include "mqtt_client.h"
#include "Ble.h"

namespace Diag {
namespace {
int knobWindow = BLE_SCAN_WINDOW, knobInterval = BLE_SCAN_INTERVAL;
int knobCoex = -1, knobPs = -1, knobTimeout = 10000;
bool knobVerbose = false;

portMUX_TYPE mux = portMUX_INITIALIZER_UNLOCKED;
char lastErr[176] = "";
int64_t lastErrUs = 0;

// counters since boot
unsigned pubs = 0, pubFails = 0, pubOver1s = 0, pubOver5s = 0, pubMaxMs = 0;
unsigned winPubs = 0, winMaxMs = 0, winOver1s = 0;  // since last DIAG line
uint64_t winTotalUs = 0;
unsigned drops = 0, writeTimeouts = 0, writeFails = 0, pingTimeouts = 0, readErrs = 0, pollErrs = 0, otherErrs = 0;
unsigned wifiDisc = 0, beaconTimeouts = 0, appReconnects = 0, connects = 0;
int lastWifiReason = 0;
int64_t connectedAtUs = 0, disconnectedAtUs = 0, lastPubOkUs = 0;
bool pendingDrop = false;
std::string dropJson;
int64_t lastLineUs = 0, lastTopicUs = 0;

int64_t nowUs() { return esp_timer_get_time(); }
unsigned upS() { return (unsigned)(nowUs() / 1000000); }

int readKnob(const char* name, int def) {
    auto s = Settings::slurp(std::string("/") + name);
    if (s.empty()) return def;
    return atoi(s.c_str());
}

const char* coexName(int c) { return c == 0 ? "wifi" : c == 1 ? "bt" : c == 2 ? "balance" : "default"; }

void applyCoex() {
    if (knobCoex < 0) return;
    esp_err_t e = esp_coex_preference_set((esp_coex_prefer_t)knobCoex);
    Log.printf("DIAG coex prefer %s -> %s\n", coexName(knobCoex), esp_err_to_name(e));
}

void applyPs() {
    if (knobPs < 0) return;
    esp_err_t e = esp_wifi_set_ps((wifi_ps_type_t)knobPs);
    wifi_ps_type_t cur = WIFI_PS_NONE;
    esp_wifi_get_ps(&cur);
    Log.printf("DIAG wifi ps %d -> %s (now %d)\n", knobPs, esp_err_to_name(e), (int)cur);
}

void onWifiEvent(void*, esp_event_base_t base, int32_t id, void* data) {
    if (base == WIFI_EVENT) {
        switch (id) {
            case WIFI_EVENT_STA_DISCONNECTED: {
                auto* d = (wifi_event_sta_disconnected_t*)data;
                wifiDisc++;
                lastWifiReason = d->reason;
                Log.printf("DIAG wifi DISCONNECTED reason=%d rssi=%d up=%u\n", d->reason, d->rssi, upS());
                break;
            }
            case WIFI_EVENT_STA_CONNECTED: {
                auto* c = (wifi_event_sta_connected_t*)data;
                Log.printf("DIAG wifi CONNECTED ch=%d up=%u\n", c->channel, upS());
                break;
            }
            case WIFI_EVENT_STA_BEACON_TIMEOUT:
                beaconTimeouts++;
                Log.printf("DIAG wifi BEACON_TIMEOUT up=%u\n", upS());
                break;
            case WIFI_EVENT_STA_BSS_RSSI_LOW:
                Log.printf("DIAG wifi RSSI_LOW up=%u\n", upS());
                break;
            default:
                break;
        }
    } else if (base == IP_EVENT && id == IP_EVENT_STA_LOST_IP) {
        Log.printf("DIAG ip LOST up=%u\n", upS());
    }
}

void persist(const char* name, int v) { spurt(std::string("/") + name, std::to_string(v)); }

void diagLine() {
    wifi_ap_record_t ap = {};
    bool haveAp = esp_wifi_sta_get_ap_info(&ap) == ESP_OK;
    wifi_phy_mode_t phy = WIFI_PHY_MODE_LR;
    esp_wifi_sta_get_negotiated_phymode(&phy);
    wifi_ps_type_t ps = WIFI_PS_NONE;
    esp_wifi_get_ps(&ps);
    unsigned avgMs = winPubs ? (unsigned)(winTotalUs / winPubs / 1000) : 0;
    Log.printf("DIAG up=%u mqtt=%d rssi=%d ch=%d phy=%d ps=%d heap=%u minHeap=%u pubs=%u avgMs=%u maxMs=%u over1s=%u "
               "| tot pubs=%u fail=%u >1s=%u >5s=%u max=%u drops=%u wto=%u wfail=%u ping=%u rd=%u poll=%u wifiDisc=%u bto=%u appRc=%u\n",
               upS(), Mqtt::connected() ? 1 : 0, haveAp ? ap.rssi : 0, haveAp ? ap.primary : 0, (int)phy, (int)ps,
               (unsigned)esp_get_free_heap_size(), (unsigned)esp_get_minimum_free_heap_size(), winPubs, avgMs, winMaxMs, winOver1s,
               pubs, pubFails, pubOver1s, pubOver5s, pubMaxMs, drops, writeTimeouts, writeFails, pingTimeouts, readErrs, pollErrs,
               wifiDisc, beaconTimeouts, appReconnects);
    winPubs = winMaxMs = winOver1s = 0;
    winTotalUs = 0;
}

void publishDiag() {
    DynamicJsonDocument d(768);
    d["up"] = upS();
    d["rssi"] = Network::rssi();
    d["pubs"] = pubs;
    d["pubFails"] = pubFails;
    d["pubOver1s"] = pubOver1s;
    d["pubOver5s"] = pubOver5s;
    d["pubMaxMs"] = pubMaxMs;
    d["drops"] = drops;
    d["writeTimeouts"] = writeTimeouts;
    d["writeFails"] = writeFails;
    d["pingTimeouts"] = pingTimeouts;
    d["readErrs"] = readErrs;
    d["pollErrs"] = pollErrs;
    d["otherErrs"] = otherErrs;
    d["wifiDisc"] = wifiDisc;
    d["lastWifiReason"] = lastWifiReason;
    d["beaconTimeouts"] = beaconTimeouts;
    d["appReconnects"] = appReconnects;
    d["connects"] = connects;
    d["scanWindow"] = knobWindow;
    d["scanInterval"] = knobInterval;
    d["coex"] = knobCoex;
    d["ps"] = knobPs;
    d["mqttTimeout"] = knobTimeout;
    d["heap"] = esp_get_free_heap_size();
    d["minHeap"] = esp_get_minimum_free_heap_size();
    pub((roomsTopic + "/diag").c_str(), 0, false, d);
}
}  // namespace

int scanWindow() { return knobWindow; }
int scanInterval() { return knobInterval; }
int mqttTimeoutMs() { return knobTimeout; }
bool verbose() { return knobVerbose; }

void Setup() {
    knobWindow = readKnob("diag_scan_window", BLE_SCAN_WINDOW);
    knobInterval = readKnob("diag_scan_interval", BLE_SCAN_INTERVAL);
    if (knobInterval < 4) knobInterval = BLE_SCAN_INTERVAL;
    if (knobWindow < 4 || knobWindow > knobInterval) knobWindow = knobInterval;
    knobCoex = readKnob("diag_coex", -1);
    knobPs = readKnob("diag_wifi_ps", -1);
    knobTimeout = readKnob("diag_mqtt_timeout", 10000);
    knobVerbose = readKnob("diag_verbose", 0) != 0;
    if (knobVerbose) {
        esp_log_level_set("mqtt_client", ESP_LOG_DEBUG);
        esp_log_level_set("transport_base", ESP_LOG_DEBUG);
        esp_log_level_set("transport", ESP_LOG_DEBUG);
    } else {
        esp_log_level_set("mqtt_client", ESP_LOG_INFO);
    }
    esp_log_level_set("wifi", ESP_LOG_INFO);
    esp_event_handler_register(WIFI_EVENT, ESP_EVENT_ANY_ID, onWifiEvent, nullptr);
    esp_event_handler_register(IP_EVENT, IP_EVENT_STA_LOST_IP, onWifiEvent, nullptr);
    applyCoex();
    applyPs();
    Log.printf("DIAG build diag/mqtt-drops: window=%d interval=%d coex=%s ps=%d mqttTimeout=%d verbose=%d\n", knobWindow,
               knobInterval, coexName(knobCoex), knobPs, knobTimeout, knobVerbose ? 1 : 0);
}

void Loop() {
    auto now = nowUs();
    if (now - lastLineUs >= 10LL * 1000000) {
        lastLineUs = now;
        diagLine();
    }
    if (Mqtt::connected()) {
        if (pendingDrop) {
            pendingDrop = false;
            pub((roomsTopic + "/diag/drop").c_str(), 0, false, dropJson.c_str(), dropJson.size());
        }
        if (now - lastTopicUs >= 60LL * 1000000) {
            lastTopicUs = now;
            publishDiag();
        }
    }
}

bool Command(const std::string& command, const std::string& pay) {
    int v = atoi(pay.c_str());
    if (command == "diag_scan_window") {
        knobWindow = v;
        persist("diag_scan_window", v);
    } else if (command == "diag_scan_interval") {
        knobInterval = v;
        persist("diag_scan_interval", v);
    } else if (command == "diag_coex") {
        knobCoex = v;
        persist("diag_coex", v);
        applyCoex();
        return true;
    } else if (command == "diag_wifi_ps") {
        knobPs = v;
        persist("diag_wifi_ps", v);
        applyPs();
        return true;
    } else if (command == "diag_mqtt_timeout") {
        knobTimeout = v;
        persist("diag_mqtt_timeout", v);
        Log.printf("DIAG mqtt timeout %d saved; applies after restart\n", v);
        return true;
    } else if (command == "diag_verbose") {
        knobVerbose = v != 0;
        persist("diag_verbose", v);
        esp_log_level_set("mqtt_client", knobVerbose ? ESP_LOG_DEBUG : ESP_LOG_INFO);
        return true;
    } else {
        return false;
    }
    // scan parameters: restart the scan with the new window/interval
    if (knobInterval < 4) knobInterval = BLE_SCAN_INTERVAL;
    if (knobWindow < 4 || knobWindow > knobInterval) knobWindow = knobInterval;
    Log.printf("DIAG scan window=%d interval=%d (duty %d%%), restarting scan\n", knobWindow, knobInterval,
               knobWindow * 100 / knobInterval);
    Ble::StopScan();  // the scan task restarts it with the new parameters
    return true;
}

void onPublish(const char* topic, size_t len, int64_t us, int rc) {
    unsigned ms = (unsigned)(us / 1000);
    pubs++;
    winPubs++;
    winTotalUs += us;
    if (ms > winMaxMs) winMaxMs = ms;
    if (ms > pubMaxMs) pubMaxMs = ms;
    if (ms >= 1000) {
        pubOver1s++;
        winOver1s++;
    }
    if (ms >= 5000) pubOver5s++;
    if (rc < 0) pubFails++;
    else lastPubOkUs = nowUs();
    if (ms >= 1000 || rc < 0 || knobVerbose)
        Log.printf("DIAG pub %ums rc=%d len=%u %s\n", (unsigned)ms, rc, (unsigned)len, topic);
}

void onMqttBeforeConnect() { Log.printf("DIAG mqtt BEFORE_CONNECT up=%u rssi=%d\n", upS(), Network::rssi()); }

void onMqttConnected() {
    connects++;
    connectedAtUs = nowUs();
    unsigned downMs = disconnectedAtUs ? (unsigned)((connectedAtUs - disconnectedAtUs) / 1000) : 0;
    Log.printf("DIAG mqtt CONNECTED up=%u downMs=%u rssi=%d\n", upS(), downMs, Network::rssi());
}

void onMqttDisconnected() {
    drops++;
    disconnectedAtUs = nowUs();
    unsigned upMs = connectedAtUs ? (unsigned)((disconnectedAtUs - connectedAtUs) / 1000) : 0;
    unsigned sinceOk = lastPubOkUs ? (unsigned)((disconnectedAtUs - lastPubOkUs) / 1000) : 0;
    char err[176];
    int64_t errAge;
    portENTER_CRITICAL(&mux);
    strlcpy(err, lastErr, sizeof(err));
    errAge = lastErrUs ? (disconnectedAtUs - lastErrUs) / 1000 : -1;
    portEXIT_CRITICAL(&mux);
    Log.printf("DIAG mqtt DISCONNECTED up=%u connectedMs=%u sinceLastPubOkMs=%u rssi=%d lastErr(%lldms ago)=%s\n", upS(), upMs,
               sinceOk, Network::rssi(), (long long)errAge, err);
    DynamicJsonDocument d(512);
    d["up"] = upS();
    d["connectedMs"] = upMs;
    d["sinceLastPubOkMs"] = sinceOk;
    d["rssi"] = Network::rssi();
    d["lastErr"] = err;
    d["lastErrAgeMs"] = errAge;
    d["drops"] = drops;
    dropJson.clear();
    serializeJson(d, dropJson);
    pendingDrop = true;
}

void onMqttError(int type, int tlsErr, int tlsStack, int sockErrno, int connRc) {
    Log.printf("DIAG mqtt ERROR type=%d esp_tls=0x%x stack=0x%x sock_errno=%d connect_rc=%d up=%u\n", type, tlsErr, tlsStack,
               sockErrno, connRc, upS());
}

void onAppReconnect(const char* why) {
    appReconnects++;
    Log.printf("DIAG app reconnect: %s up=%u\n", why, upS());
}

void noteLogLine(const char* line, size_t len) {
    if (!line || !len) return;
    // Only remember esp-mqtt / transport / tls errors and warnings.
    bool interesting = (strstr(line, "mqtt_client") || strstr(line, "transport") || strstr(line, "esp-tls")) &&
                       (line[0] == 'E' || line[0] == 'W' || strstr(line, "E (") || strstr(line, "W ("));
    if (!interesting) return;
    if (strstr(line, "Writing didn't complete")) writeTimeouts++;
    else if (strstr(line, "Writing failed")) writeFails++;
    else if (strstr(line, "No PING_RESP") || strstr(line, "Can't send ping")) pingTimeouts++;
    else if (strstr(line, "transport_read") || strstr(line, "mqtt_message_receive") || strstr(line, "reading MQTT")) readErrs++;
    else if (strstr(line, "Poll read error")) pollErrs++;
    else otherErrs++;
    portENTER_CRITICAL(&mux);
    size_t n = len < sizeof(lastErr) - 1 ? len : sizeof(lastErr) - 1;
    memcpy(lastErr, line, n);
    while (n && (lastErr[n - 1] == '\n' || lastErr[n - 1] == '\r')) n--;
    lastErr[n] = 0;
    lastErrUs = nowUs();
    portEXIT_CRITICAL(&mux);
}
}  // namespace Diag
