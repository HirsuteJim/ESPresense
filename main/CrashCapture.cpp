// DIAG: keep the last panic's reason and backtrace in RTC memory (survives the reboot),
// then report it over Log and MQTT on the next boot. Linked with -Wl,--wrap=esp_panic_handler.
#include "CrashCapture.h"

#include <cstring>

#include "Logger.h"
#include "esp_attr.h"
#include "esp_debug_helpers.h"
#include "esp_private/panic_internal.h"
#include "globals.h"
#include "mqtt.h"
#include "xtensa_context.h"

namespace {
constexpr uint32_t kMagic = 0xC0DE5A17;
struct Crash {
    uint32_t magic;
    uint32_t exccause, excvaddr;
    uint32_t n;
    uint32_t pc[16];
    char reason[96];
    char desc[48];
};
RTC_NOINIT_ATTR Crash crash;
Crash last;  // copy taken at boot
bool haveLast = false, reported = false;

inline uint32_t fixPc(uint32_t pc) {
    if (pc & 0x80000000) pc = (pc & 0x3fffffff) | 0x40000000;
    return pc;
}
}  // namespace

extern "C" void __real_esp_panic_handler(panic_info_t* info);
extern "C" void __wrap_esp_panic_handler(panic_info_t* info) {
    crash.magic = kMagic;
    crash.n = 0;
    crash.reason[0] = crash.desc[0] = 0;
    if (info) {
        if (info->reason) strlcpy(crash.reason, info->reason, sizeof(crash.reason));
        if (info->description) strlcpy(crash.desc, info->description, sizeof(crash.desc));
        const XtExcFrame* f = (const XtExcFrame*)info->frame;
        if (f) {
            crash.exccause = f->exccause;
            crash.excvaddr = f->excvaddr;
            esp_backtrace_frame_t bt = {};
            bt.pc = f->pc;
            bt.sp = f->a1;
            bt.next_pc = f->a0;
            bt.exc_frame = f;
            crash.pc[crash.n++] = fixPc(bt.pc);
            while (crash.n < 16 && bt.next_pc && esp_backtrace_get_next_frame(&bt)) crash.pc[crash.n++] = fixPc(bt.pc);
        }
    }
    __real_esp_panic_handler(info);
}

namespace CrashCapture {
void Boot() {
    if (crash.magic == kMagic) {
        last = crash;
        haveLast = true;
    }
    crash.magic = 0;
    if (!haveLast) return;
    std::string bt;
    for (uint32_t i = 0; i < last.n && i < 16; i++) {
        char b[12];
        snprintf(b, sizeof(b), " 0x%08lx", (unsigned long)last.pc[i]);
        bt += b;
    }
    last.reason[sizeof(last.reason) - 1] = 0;
    last.desc[sizeof(last.desc) - 1] = 0;
    Log.printf("DIAG CRASH reason='%s' desc='%s' exccause=%lu excvaddr=0x%08lx bt:%s\n", last.reason, last.desc,
               (unsigned long)last.exccause, (unsigned long)last.excvaddr, bt.c_str());
}

void Loop() {
    if (!haveLast || reported || !Mqtt::connected()) return;
    std::string bt;
    for (uint32_t i = 0; i < last.n && i < 16; i++) {
        char b[12];
        snprintf(b, sizeof(b), "0x%08lx ", (unsigned long)last.pc[i]);
        bt += b;
    }
    std::string msg = std::string("{\"reason\":\"") + last.reason + "\",\"desc\":\"" + last.desc + "\",\"exccause\":" +
                      std::to_string(last.exccause) + ",\"bt\":\"" + bt + "\"}";
    for (auto& ch : msg)
        if (ch == '\n' || ch == '\r') ch = ' ';
    if (pub((roomsTopic + "/diag/crash").c_str(), 0, true, msg.c_str(), msg.size())) reported = true;
}
}  // namespace CrashCapture
