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
#include "esp_wnm.h"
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
bool knobEnqueue = true;
int knobRediscover = 120;
volatile uint32_t enqFull = 0, rediscoverSkipped = 0, rediscoverSent = 0;
bool knobAsync = true, knobRoam = true;
int knobRoamRssi = -75;
volatile uint32_t asyncDrops = 0, asyncSent = 0, rssiLows = 0, btmQueries = 0;
volatile bool armRssi = false, rssiLowFlag = false;
int64_t lastRssiPollUs = 0;
volatile uint32_t rssiPollLows = 0;
int64_t lastBtmUs = 0;

portMUX_TYPE mux = portMUX_INITIALIZER_UNLOCKED;
const char* lastErrFmt = "";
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

struct WifiEv { int kind; int reason; int rssi; unsigned up; };
WifiEv evq[16];
volatile unsigned evHead = 0, evTail = 0;  // single producer (event task), single consumer (loop)

void pushEv(int kind, int reason, int rssi) {
    unsigned h = evHead;
    if (h - evTail >= 16) return;  // full: drop
    evq[h % 16] = {kind, reason, rssi, upS()};
    evHead = h + 1;
}

void onWifiEvent(void*, esp_event_base_t base, int32_t id, void* data) {
    if (base == WIFI_EVENT) {
        if (id == WIFI_EVENT_STA_DISCONNECTED) {
            auto* d = (wifi_event_sta_disconnected_t*)data;
            wifiDisc++;
            lastWifiReason = d->reason;
            pushEv(1, d->reason, d->rssi);
        } else if (id == WIFI_EVENT_STA_BSS_RSSI_LOW) {
            rssiLows++;
            rssiLowFlag = true;
        } else if (id == WIFI_EVENT_STA_CONNECTED) {
            armRssi = true;
            pushEv(2, ((wifi_event_sta_connected_t*)data)->channel, 0);
        } else if (id == WIFI_EVENT_STA_BEACON_TIMEOUT) {
            beaconTimeouts++;
            pushEv(3, 0, 0);
        }
    } else if (base == IP_EVENT && id == IP_EVENT_STA_LOST_IP) {
        pushEv(4, 0, 0);
    }
}

void printEvents() {
    static const char* const names[] = {"?", "DISCONNECTED", "CONNECTED", "BEACON_TIMEOUT", "LOST_IP"};
    while (evTail != evHead) {
        WifiEv e = evq[evTail % 16];
        evTail = evTail + 1;
        Log.printf("DIAG wifi %s reason/ch=%d rssi=%d at up=%u\n", names[e.kind], e.reason, e.rssi, e.up);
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
    d["enqueue"] = knobEnqueue ? 1 : 0;
    d["rediscover"] = knobRediscover;
    d["enqFull"] = (unsigned)enqFull;
    d["rediscSkipped"] = (unsigned)rediscoverSkipped;
    d["rediscSent"] = (unsigned)rediscoverSent;
    d["outbox"] = Mqtt::outboxSize();
    d["async"] = knobAsync ? 1 : 0;
    d["asyncSent"] = (unsigned)asyncSent;
    d["asyncDrops"] = (unsigned)asyncDrops;
    d["asyncQ"] = Mqtt::asyncDepth();
    d["roam"] = knobRoam ? 1 : 0;
    d["rssiLows"] = (unsigned)rssiLows;
    d["btmQueries"] = (unsigned)btmQueries;
    d["rssiPollLows"] = (unsigned)rssiPollLows;
    d["btmSupported"] = esp_wnm_is_btm_supported_connection() ? 1 : 0;
    { wifi_ap_record_t ap; if (esp_wifi_sta_get_ap_info(&ap) == ESP_OK) { d["rssi"] = ap.rssi; d["chan"] = ap.primary; } }
    d["heap"] = esp_get_free_heap_size();
    d["minHeap"] = esp_get_minimum_free_heap_size();
    pub((roomsTopic + "/diag").c_str(), 0, false, d);
}
}  // namespace

int scanWindow() { return knobWindow; }
int scanInterval() { return knobInterval; }
int mqttTimeoutMs() { return knobTimeout; }
bool enqueueReports() { return knobEnqueue; }
bool asyncReports() { return knobAsync; }
void onAsyncDrop() { asyncDrops++; }
void onAsyncSent() { asyncSent++; }
int rediscoverSec() { return knobRediscover; }
void onEnqueueFull() { enqFull++; }
void onRediscover(bool skipped) { if (skipped) rediscoverSkipped++; else rediscoverSent++; }
bool verbose() { return knobVerbose; }

void Setup() {
    knobWindow = readKnob("diag_scan_window", BLE_SCAN_WINDOW);
    knobInterval = readKnob("diag_scan_interval", BLE_SCAN_INTERVAL);
    if (knobInterval < 4) knobInterval = BLE_SCAN_INTERVAL;
    if (knobWindow < 4 || knobWindow > knobInterval) knobWindow = knobInterval;
    knobCoex = readKnob("diag_coex", -1);
    knobPs = readKnob("diag_wifi_ps", -1);
    knobTimeout = readKnob("diag_mqtt_timeout", 60000);
    knobAsync = readKnob("diag_async", 1) != 0;
    knobRoam = readKnob("diag_roam", 1) != 0;
    knobRoamRssi = readKnob("diag_roam_rssi", -75);
    knobEnqueue = readKnob("diag_enqueue", 1) != 0;
    knobRediscover = readKnob("diag_rediscover", 120);
    knobVerbose = readKnob("diag_verbose", 0) != 0;
    if (knobVerbose) {
        esp_log_level_set("mqtt_client", ESP_LOG_ERROR);
        esp_log_level_set("transport_base", ESP_LOG_ERROR);
        esp_log_level_set("transport", ESP_LOG_ERROR);
    } else {
        esp_log_level_set("mqtt_client", ESP_LOG_ERROR);
    }
    // wifi stays at the global ERROR level: INFO lines are formatted on the small-stack wifi task (D3 panics)
    esp_event_handler_register(WIFI_EVENT, ESP_EVENT_ANY_ID, onWifiEvent, nullptr);
    esp_event_handler_register(IP_EVENT, IP_EVENT_STA_LOST_IP, onWifiEvent, nullptr);
    applyCoex();
    applyPs();
    armRssi = true;  // DIAG v501k: Wi-Fi connected before this handler existed, so arm now
    Log.printf("DIAG build v501k: window=%d interval=%d coex=%s ps=%d mqttTimeout=%d async=%d enqueue=%d rediscover=%d roam=%d/%d\n", knobWindow,
               knobInterval, coexName(knobCoex), knobPs, knobTimeout, knobAsync ? 1 : 0, knobEnqueue ? 1 : 0, knobRediscover, knobRoam ? 1 : 0, knobRoamRssi);
}

void printMqttEvents();
void roamLoop() {
    if (!knobRoam) return;
    {
        // DIAG v501k: poll too; the RSSI-low event fires only on a downward crossing after arming.
        int64_t now = esp_timer_get_time();
        if (now - lastRssiPollUs > 30LL * 1000000) {
            lastRssiPollUs = now;
            wifi_ap_record_t ap;
            if (esp_wifi_sta_get_ap_info(&ap) == ESP_OK && ap.rssi < knobRoamRssi) { rssiPollLows++; rssiLowFlag = true; }
        }
    }
    if (armRssi) {
        armRssi = false;
        esp_wifi_set_rssi_threshold(knobRoamRssi);
    }
    if (rssiLowFlag) {
        rssiLowFlag = false;
        int64_t now = esp_timer_get_time();
        if (now - lastBtmUs > 300LL * 1000000 && esp_wnm_is_btm_supported_connection()) {
            lastBtmUs = now;
            int rc = esp_wnm_send_bss_transition_mgmt_query(REASON_RSSI, NULL, 0);
            btmQueries++;
            Log.printf("DIAG roam: RSSI below %d, BTM query rc=%d\n", knobRoamRssi, rc);
        }
        armRssi = true;  // the low-RSSI event fires once per threshold; re-arm
    }
}

void Loop() {
    printEvents();
    roamLoop();
    printMqttEvents();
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
    } else if (command == "diag_async") {
        knobAsync = v != 0;
        persist("diag_async", v);
        return true;
    } else if (command == "diag_roam") {
        knobRoam = v != 0;
        persist("diag_roam", v);
        Log.printf("DIAG roam %d saved; rm/btm apply after restart\n", v);
        return true;
    } else if (command == "diag_roam_rssi") {
        knobRoamRssi = v;
        persist("diag_roam_rssi", v);
        armRssi = true;
        return true;
    } else if (command == "diag_enqueue") {
        knobEnqueue = v != 0;
        persist("diag_enqueue", v);
        return true;
    } else if (command == "diag_rediscover") {
        knobRediscover = v;
        persist("diag_rediscover", v);
        return true;
    } else if (command == "diag_verbose") {
        knobVerbose = v != 0;
        persist("diag_verbose", v);
        esp_log_level_set("mqtt_client", ESP_LOG_ERROR);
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
}

// --- events from other tasks: record only, printed by Loop() -----------------------------
namespace {
struct MqEv {
    int kind;  // 1 before-connect, 2 connected, 3 disconnected, 4 error, 5 app reconnect
    unsigned up, a, b, c;
    int d, e, f;
    long long g;
    const char* s;
};
MqEv mq[16];
volatile unsigned mqHead = 0, mqTail = 0;
portMUX_TYPE mqMux = portMUX_INITIALIZER_UNLOCKED;
void pushMq(const MqEv& ev) {
    portENTER_CRITICAL(&mqMux);
    if (mqHead - mqTail < 16) {
        mq[mqHead % 16] = ev;
        mqHead = mqHead + 1;
    }
    portEXIT_CRITICAL(&mqMux);
}
}  // namespace

void printMqttEvents() {
    while (true) {
        MqEv ev;
        portENTER_CRITICAL(&mqMux);
        bool have = mqTail != mqHead;
        if (have) {
            ev = mq[mqTail % 16];
            mqTail = mqTail + 1;
        }
        portEXIT_CRITICAL(&mqMux);
        if (!have) return;
        switch (ev.kind) {
            case 1: Log.printf("DIAG mqtt BEFORE_CONNECT up=%u\n", ev.up); break;
            case 2: Log.printf("DIAG mqtt CONNECTED up=%u downMs=%u\n", ev.up, ev.a); break;
            case 3: {
                std::string err(ev.s ? ev.s : "");
                while (!err.empty() && (err.back() == '\n' || err.back() == '\r')) err.pop_back();
                Log.printf("DIAG mqtt DISCONNECTED up=%u connectedMs=%u sinceLastPubOkMs=%u drops=%u lastErr(%ldms ago)=%s\n",
                           ev.up, ev.a, ev.b, ev.c, (long)ev.g, err.c_str());
                DynamicJsonDocument d(512);
                d["up"] = ev.up;
                d["connectedMs"] = ev.a;
                d["sinceLastPubOkMs"] = ev.b;
                d["drops"] = ev.c;
                d["lastErr"] = err;
                d["lastErrAgeMs"] = ev.g;
                d["rssi"] = Network::rssi();
                dropJson.clear();
                serializeJson(d, dropJson);
                pendingDrop = true;
                break;
            }
            case 4:
                Log.printf("DIAG mqtt ERROR type=%u esp_tls=0x%x stack=0x%x sock_errno=%d connect_rc=%d up=%u\n", ev.a,
                           (unsigned)ev.b, (unsigned)ev.c, ev.d, ev.e, ev.up);
                break;
            case 5: Log.printf("DIAG app reconnect (timer -> esp_mqtt_client_reconnect) up=%u\n", ev.up); break;
        }
    }
}

void onMqttBeforeConnect() { pushMq({1, upS(), 0, 0, 0, 0, 0, 0, 0, nullptr}); }

void onMqttConnected() {
    connects++;
    connectedAtUs = nowUs();
    unsigned downMs = disconnectedAtUs ? (unsigned)((connectedAtUs - disconnectedAtUs) / 1000) : 0;
    pushMq({2, upS(), downMs, 0, 0, 0, 0, 0, 0, nullptr});
}

void onMqttDisconnected() {
    drops++;
    disconnectedAtUs = nowUs();
    unsigned upMs = connectedAtUs ? (unsigned)((disconnectedAtUs - connectedAtUs) / 1000) : 0;
    unsigned sinceOk = lastPubOkUs ? (unsigned)((disconnectedAtUs - lastPubOkUs) / 1000) : 0;
    const char* errFmt;
    long long errAge;
    portENTER_CRITICAL(&mux);
    errFmt = lastErrFmt;
    errAge = lastErrUs ? (disconnectedAtUs - lastErrUs) / 1000 : -1;
    portEXIT_CRITICAL(&mux);
    pushMq({3, upS(), upMs, sinceOk, drops, 0, 0, 0, errAge, errFmt});
}

void onMqttError(int type, int tlsErr, int tlsStack, int sockErrno, int connRc) {
    pushMq({4, upS(), (unsigned)type, (unsigned)tlsErr, (unsigned)tlsStack, sockErrno, connRc, 0, 0, nullptr});
}

void onAppReconnect(const char*) {
    appReconnects++;
    pushMq({5, upS(), 0, 0, 0, 0, 0, 0, 0, nullptr});
}

void noteLogFmt(const char* fmt) {
    // ESP_LOGE/W formats are "<color>E (%lu) %s: <message>\n": the message text is in fmt itself.
    if (!fmt) return;
    const char* m = nullptr;
    if ((m = strstr(fmt, "Writing didn't complete"))) writeTimeouts++;
    else if ((m = strstr(fmt, "Writing failed"))) writeFails++;
    else if ((m = strstr(fmt, "No PING_RESP")) || (m = strstr(fmt, "Can't send ping"))) pingTimeouts++;
    else if ((m = strstr(fmt, "transport_read")) || (m = strstr(fmt, "mqtt_message_receive")) ||
             (m = strstr(fmt, "Network timeout while reading"))) readErrs++;
    else if ((m = strstr(fmt, "Poll read error"))) pollErrs++;
    else if ((m = strstr(fmt, "Error transport connect")) || (m = strstr(fmt, "MQTT connect failed"))) otherErrs++;
    if (!m) return;
    portENTER_CRITICAL(&mux);
    lastErrFmt = m;
    lastErrUs = nowUs();
    portEXIT_CRITICAL(&mux);
}
}  // namespace Diag
