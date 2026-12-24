#pragma once
// DIAG: last panic reason + backtrace kept in RTC memory across the reboot.
namespace CrashCapture {
void Boot();  // early in setup(): log the previous crash, if any
void Loop();  // publish it once as <room>/diag/crash (retained) when MQTT is up
}  // namespace CrashCapture
