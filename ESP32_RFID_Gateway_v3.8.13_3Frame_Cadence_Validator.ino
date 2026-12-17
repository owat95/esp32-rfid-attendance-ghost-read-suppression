/*
 * ==============================================================
 *   ESP32 RFID GATEWAY v3.8.13
 *   - RFID UART2 input (RX GPIO 16)
 *   - ESP-NOW receiver (deferred via FreeRTOS queue)
 *   - Offline attendance queue (RAM, max 100)
 *   - Batch POST to API (5 records / 30s interval)
 *   - Multi-recipient Telegram (hybrid: toggle + per-device bot)
 *   - Telegram test button + status tracking + error classification
 *   - Local WebServer (STA + AP setup mode)
 *   - Admin login (session cookie token)
 *   - OTA firmware upload via web
 *   - Critical event log (4 KB, 24h rotation, attendance reserve)
 *   - Buzzer source trace (last 10 events in RAM; no flash writes for normal taps)
 *   - RTC time reuse after software restart; NTP on invalid clock, refresh every 6h
 *   - Strict UART RFID framing: STX + 10 UID HEX + 2 XOR HEX + ETX
   - Raw UART frame diagnostics; malformed frames never reach attendance queue
   - Expanded API, RFID, ESP-NOW and queue diagnostics
 *   - Buzzer events (passive, GPIO 18, +2 octave = resonant ~2000Hz)
 *   - LED Power GPIO 13 (always ON)
 *   - LED Tap GPIO 4 (active-high)
 *   - Built-in LED GPIO 2
 *
 * Board: ESP32 Dev Module (classic), Arduino-ESP32 Core 3.x
 * Copyright www.rajacyber.net
 * ==============================================================
 */

#include <Arduino.h>
#include <WiFi.h>
#include <WebServer.h>
#include <Preferences.h>
#include <LittleFS.h>
#include <esp_now.h>
#include <HTTPClient.h>
#include <Update.h>
#include <esp_system.h>
#include <ArduinoJson.h>
#include <time.h>
#include <esp_sntp.h>
#include <sys/time.h>
#include <ctype.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>
#include <freertos/task.h>

// Local credentials are deliberately kept outside the public repository.
// Copy secrets.example.h to secrets.h and set private values before compiling.
#include "secrets.h"

#ifndef RFID_DEFAULT_ADMIN_PASSWORD
#error "Define RFID_DEFAULT_ADMIN_PASSWORD in secrets.h"
#endif
#ifndef RFID_SETUP_AP_PASSWORD
#error "Define RFID_SETUP_AP_PASSWORD in secrets.h"
#endif

// Increase Arduino loopTask stack: HTTP/TLS + JSON processing need headroom.
SET_LOOP_TASK_STACK_SIZE(16 * 1024);

// ============================================================
// PINS
// ============================================================
#define RXD2          16
#ifndef LED_BUILTIN
#define LED_BUILTIN   2
#endif
#define LED_PIN       4
#define BUZZER_PIN    18
#define LED_POWER     13
#define LED_TAP_ON    HIGH
#define LED_TAP_OFF   LOW

HardwareSerial RFID(2);

// ============================================================
// BUZZER NOTES (+2 octave, mendekati resonant ~2000 Hz)
// ============================================================
#define NOTE_C4  1047
#define NOTE_D4  1175
#define NOTE_E4  1319
#define NOTE_F4  1397
#define NOTE_G4  1568
#define NOTE_A4  1760
#define NOTE_B4  1976
#define NOTE_C5  2093
#define NOTE_D5  2349
#define NOTE_E5  2637
#define NOTE_F5  2794
#define NOTE_G5  3136
#define NOTE_C6  4186

// ============================================================
// DEFAULT CONFIGURATION
// ============================================================
String TELEGRAM_TOKEN = "";
String TELEGRAM_CHATIDS = "";
bool TELEGRAM_ENABLED = true;
String API_URL = "https://ems-service-worker.ui-digital.com/api/attendance/v3/set-attendance";
String DEVICE_ID = "";
String SECRET_CODE = "";
String WIFI_SSID = "";
String WIFI_PASS = "";
String SCHOOL_NAME = "UI DIGITAL";
String ADMIN_PASSWORD = RFID_DEFAULT_ADMIN_PASSWORD;
// Setup AP password comes from the ignored local secrets.h file.
static const char *AP_PASSWORD = RFID_SETUP_AP_PASSWORD;
String sessionToken = "";
unsigned long sessionCreatedAt = 0;
const unsigned long SESSION_TTL_MS = 30UL * 60UL * 1000UL;
uint8_t loginFailures = 0;
unsigned long loginLockUntil = 0;
const uint8_t MAX_LOGIN_FAILURES = 5;
const unsigned long LOGIN_LOCK_MS = 5UL * 60UL * 1000UL;

const char *FW_VERSION = "v3.8.13";
const char *FW_COPYRIGHT = "www.rajacyber.net";

// ============================================================
// TELEGRAM HYBRID — STATUS TRACKING
// ============================================================
enum TgStatus : uint8_t {
    TG_OK = 0, TG_DISABLED, TG_NOT_CONFIGURED, TG_NO_WIFI, TG_NO_NTP,
    TG_INVALID_TOKEN, TG_BOT_BLOCKED, TG_BAD_CHAT_ID, TG_RATE_LIMIT,
    TG_NETWORK_ERROR, TG_SERVER_ERROR, TG_UNKNOWN_ERROR
};

TgStatus lastTgStatus = TG_DISABLED;
String lastTgErrorDetail = "";
unsigned long lastTgAttempt = 0;
unsigned long lastTgSuccess = 0;
uint32_t tgSuccessCount = 0;
uint32_t tgFailCount = 0;

const char* tgStatusName(uint8_t s) {
    switch (s) {
        case TG_OK: return "OK";
        case TG_DISABLED: return "Nonaktif";
        case TG_NOT_CONFIGURED: return "Belum dikonfigurasi";
        case TG_NO_WIFI: return "WiFi terputus";
        case TG_NO_NTP: return "NTP belum sinkron";
        case TG_INVALID_TOKEN: return "Token bot invalid/usang";
        case TG_BOT_BLOCKED: return "Bot diblokir user";
        case TG_BAD_CHAT_ID: return "Chat ID tidak valid";
        case TG_RATE_LIMIT: return "Rate limit Telegram";
        case TG_NETWORK_ERROR: return "Error jaringan";
        case TG_SERVER_ERROR: return "Server Telegram error";
        default: return "Error tidak diketahui";
    }
}

String formatDuration(unsigned long sec) {
    if (sec < 60) return String(sec) + "s";
    if (sec < 3600) return String(sec / 60) + "m " + String(sec % 60) + "s";
    return String(sec / 3600) + "h " + String((sec % 3600) / 60) + "m";
}

// ============================================================
// OBJECTS
// ============================================================
Preferences preferences;
WebServer server(80);

bool otaUploadStarted = false;
bool otaUploadFinished = false;
bool otaUploadFailed = false;
String otaError = "";

// Critical event log: small, daily/24-hour rotation, attendance storage has priority.
static const char *CRITICAL_LOG_FILE = "/critical.log";
static const size_t CRITICAL_LOG_MAX_BYTES = 4096;             // Maksimum 4 KB
static const uint32_t CRITICAL_LOG_FREE_RESERVE_BYTES = 20UL * 1024UL; // Cadangan LittleFS untuk antrean absensi
volatile bool flagApClientDisconnected = false;
volatile bool flagApStopped = false;

// ============================================================
// OFFLINE QUEUE (persistent LittleFS journal)
// ============================================================
#define MAX_QUEUE 100

struct QueueItem {
    char rfid[12];
    char timestamp[20];
};

QueueItem queueItems[MAX_QUEUE];
int queueCount = 0;
bool queueStorageReady = false;
const char *QUEUE_FILE = "/attendance.json";

const unsigned long QUEUE_INTERVAL = 30000UL;
unsigned long lastQueueSend = 0;

// ============================================================
// ESP-NOW
// ============================================================
typedef struct struct_message {
    char uid[12];
    char device_id[20];
} struct_message;

QueueHandle_t espNowRxQueue = nullptr;
static const UBaseType_t ESPNOW_RX_QUEUE_LENGTH = 100;
volatile uint32_t espNowDroppedCount = 0;

// ============================================================
// TIMING & STATE
// ============================================================
unsigned long HEARTBEAT_INTERVAL = 1800000UL;
const unsigned long DEBOUNCE_DELAY = 3000UL;

unsigned long lastHeartbeat = 0;
unsigned long lastReconnect = 0;
uint8_t reconnectAttempts = 0;

volatile bool flagWifiLost = false;
volatile bool flagWifiRestored = false;
bool isBooted = false;
bool ntpSynced = false;

// Reader UART frame: STX + 10 ASCII HEX UID chars + 2 ASCII HEX XOR-checksum chars + ETX.
// The checksum is XOR of the five decoded UID bytes. No UID whitelist/blacklist is used.
// A frame is dispatched only after 3 matching valid frames with plausible cadence.
// A per-presentation latch prevents repeated dispatch while the same tag remains in range.
static const uint8_t RFID_UART_EXPECTED_UID_LEN = 10;
static const uint8_t RFID_UART_EXPECTED_FRAME_LEN = 12;
static const uint8_t RFID_UART_FRAME_MAX_STORED = 32;
static const uint32_t RFID_UART_FRAME_TIMEOUT_MS = 500;
char rfidUartFrame[RFID_UART_FRAME_MAX_STORED + 1] = {0};
uint8_t rfidUartStoredLength = 0;
uint16_t rfidUartTotalLength = 0;
bool rfidUartFrameActive = false;
bool rfidUartFrameOverflow = false;
unsigned long rfidUartLastByteMs = 0;
uint32_t rfidUartOutsideFrameBytes = 0;
unsigned long lastRfidUartNoiseLogMs = 0;

// ============================================================
// RFID 3-FRAME CADENCE VALIDATOR (v3.8.13)
// ============================================================
static const uint8_t RFID_REQUIRED_CONSECUTIVE_HITS = 3;
static const uint32_t RFID_MIN_INTER_FRAME_MS = 25UL;
static const uint32_t RFID_MAX_INTER_FRAME_MS = 220UL;
// Consider the same presentation ended only after this much valid-frame silence.
static const uint32_t RFID_PRESENTATION_RELEASE_MS = 500UL;

String rfidCandidateUid = "";
uint32_t rfidLastCandidateMs = 0;
uint8_t rfidCandidateHits = 0;

bool rfidPresentationLatched = false;
String rfidLatchedUid = "";
uint32_t rfidLastValidFrameMs = 0;
uint32_t rfidLatchedSuppressedFrames = 0;

String lastUID = "";
unsigned long lastReadTime = 0;

// Buzzer source trace stays in RAM: normal attendance beeps must not wear LittleFS.
static const uint8_t BUZZER_HISTORY_SIZE = 10;
String buzzerHistory[BUZZER_HISTORY_SIZE];
uint8_t buzzerHistoryCount = 0;
uint8_t buzzerHistoryNext = 0;
static const uint8_t RFID_FRAME_HISTORY_SIZE = 10;
String rfidFrameHistory[RFID_FRAME_HISTORY_SIZE];
uint8_t rfidFrameHistoryCount = 0;
uint8_t rfidFrameHistoryNext = 0;
String buzzerContext = "SYSTEM";

// Rate limits keep repeated faults from filling the 4 KB critical log.
unsigned long lastInvalidUidLogMs = 0;
uint32_t invalidUidSuppressed = 0;
unsigned long lastQueueFullLogMs = 0;
unsigned long lastApiFailureLogMs = 0;
String lastApiFailureEvent = "";
uint32_t apiFailureSuppressed = 0;
unsigned long lastApiSuccessLogMs = 0;
uint32_t apiSuccessBatchesSuppressed = 0;
uint32_t apiSuccessRecordsSuppressed = 0;
volatile uint32_t espNowInvalidCount = 0;
volatile bool flagNtpSyncCompleted = false;
bool ntpClientStarted = false;
uint32_t lastNtpSyncEpoch = 0;

// ============================================================
// FORWARD DECLARATIONS
// ============================================================
void notifyOnline();
void notifyWifiLost();
void notifyWifiRestored();
void notifyHeartbeat();
bool ensureTimeSynced();
int countChatIds(const String &ids);
TgStatus sendTelegramToChatDetailed(const String &chatId, const String &message, String &errDetail);
bool sendTelegramToChat(String chatId, String message);
bool sendTelegram(String message);
bool sendBatchToAPI();
void processAttendance(const String &uid);
void ledBlink(int times);
void ledSuccess();
void ledFailed();
void ledTap();
void OnDataRecv(const esp_now_recv_info *info, const uint8_t *incomingData, int len);
void WiFiEvent(WiFiEvent_t event);
void handleLogin();
void handleAuth();
void handleConfig();
void handleSave();
void handleReset();
void handleTestFeedback();
void handleTestTelegram();
bool isAuth();
void handleOTAPage();
void handleOTAUpload();
void handleOTAUploadChunk();
bool hasPendingAttendance();
void registerWebRoutes();
bool connectWiFi();
String htmlEscape(const String &value);
String getTimestamp();
const char *resetReasonName(esp_reset_reason_t reason);
void rotateCriticalLogIfNeeded();
void logCriticalEvent(const char *event, const String &detail = "");
void recordBuzzerDiagnostic(const char *soundName, const String &source);
void recordRfidFrameDiagnostic(bool etxValid, uint16_t frameLength, bool overflow,
                               bool hexValid, bool checksumValid,
                               const char *result, const char *reason,
                               const String &rawAscii, const String &rawBytes,
                               const String &detail = "");
void recordRfidStateDiagnostic(const char *status, const String &detail);
void resetRfidCandidate(const char *resetReason);
void expireRfidPresentationIfQuiet(uint32_t nowMs);
void checkRfidCandidateTimeout();
void recordRfidUartNoise(uint32_t count, uint8_t lastByte);
bool isValidRawUid(const String &uid);
void logApiFailure(const char *event, const String &detail);
void logApiSuccess(uint32_t recordCount);
void logInvalidUid(const String &rawUid, const char *reason);
void handleRfidUartByte(uint8_t value);
void finishRfidUartFrame(bool etxValid, const char *forcedReason = nullptr);
void checkRfidUartFrameTimeout();
void ntpSyncNotification(struct timeval *tv);
void saveLastNtpSyncEpoch();
void startNtpClient();
void handleCriticalEventsPage();
void handleQueuePage();
void handleQueueRelease();
bool saveQueueToFlash();
void loadQueueFromFlash();
void ensureProvisioningCredentials();
bool validHttpsUrl(const String &url);

// Sound functions
void soundBootReady();
void soundBootNoAP();
void soundBootFailed();
void soundTapSuccess();
void soundTapLate();
void soundTapHome();
void soundTapFailed();
void soundApiSuccess();
void soundApiFailed();
void soundQueueFull();
void soundWifiLost();
void soundWifiRestored();

// ============================================================
// BUZZER
// ============================================================
void recordBuzzerDiagnostic(const char *soundName, const String &source) {
    String stamp;
    if (time(nullptr) > 1700000000) stamp = getTimestamp();
    else stamp = "uptime=" + String(millis() / 1000UL) + "s";

    String entry = stamp + " | " + String(soundName ? soundName : "UNKNOWN") +
                   " | source=" + source;
    buzzerHistory[buzzerHistoryNext] = entry;
    buzzerHistoryNext = (buzzerHistoryNext + 1) % BUZZER_HISTORY_SIZE;
    if (buzzerHistoryCount < BUZZER_HISTORY_SIZE) buzzerHistoryCount++;
    Serial.println("[BUZZER_DIAG] " + entry);
}

void recordRfidFrameDiagnostic(bool etxValid, uint16_t frameLength, bool overflow,
                               bool hexValid, bool checksumValid,
                               const char *result, const char *reason,
                               const String &rawAscii, const String &rawBytes,
                               const String &detail) {
    String stamp;
    if (time(nullptr) > 1700000000) stamp = getTimestamp();
    else stamp = "uptime=" + String(millis() / 1000UL) + "s";

    String entry = stamp + " | " + String(result ? result : "UNKNOWN") +
                   " | stx=VALID etx=" + (etxValid ? String("VALID") : String("MISSING")) +
                   " len=" + String(frameLength) +
                   " overflow=" + (overflow ? String("YES") : String("NO")) +
                   " hex=" + (hexValid ? String("VALID") : String("INVALID")) +
                   " checksum=" + (checksumValid ? String("VALID") : String("INVALID")) +
                   " raw_ascii=\"" + rawAscii + "\" raw_bytes=" + rawBytes;
    if (reason && reason[0]) entry += " reason=" + String(reason);
    if (detail.length()) entry += " detail=" + detail;

    rfidFrameHistory[rfidFrameHistoryNext] = entry;
    rfidFrameHistoryNext = (rfidFrameHistoryNext + 1) % RFID_FRAME_HISTORY_SIZE;
    if (rfidFrameHistoryCount < RFID_FRAME_HISTORY_SIZE) rfidFrameHistoryCount++;
}

void recordRfidStateDiagnostic(const char *status, const String &detail) {
    String stamp;
    if (time(nullptr) > 1700000000) stamp = getTimestamp();
    else stamp = "uptime=" + String(millis() / 1000UL) + "s";

    String entry = stamp + " | " + String(status ? status : "RFID_STATE") +
                   " | " + detail;
    rfidFrameHistory[rfidFrameHistoryNext] = entry;
    rfidFrameHistoryNext = (rfidFrameHistoryNext + 1) % RFID_FRAME_HISTORY_SIZE;
    if (rfidFrameHistoryCount < RFID_FRAME_HISTORY_SIZE) rfidFrameHistoryCount++;
}

void resetRfidCandidate(const char *resetReason) {
    if (rfidCandidateHits > 0) {
        String detail = "uid=" + rfidCandidateUid +
                        " hits=" + String(rfidCandidateHits) + "/" +
                        String(RFID_REQUIRED_CONSECUTIVE_HITS) +
                        " reason=" + String(resetReason ? resetReason : "unknown");
        recordRfidStateDiagnostic("CANDIDATE_RESET", detail);
    }

    rfidCandidateUid = "";
    rfidLastCandidateMs = 0;
    rfidCandidateHits = 0;
}

void expireRfidPresentationIfQuiet(uint32_t nowMs) {
    if (rfidPresentationLatched &&
        (uint32_t)(nowMs - rfidLastValidFrameMs) > RFID_PRESENTATION_RELEASE_MS) {
        String detail = "uid=" + rfidLatchedUid +
                        " quiet_ms=" + String((uint32_t)(nowMs - rfidLastValidFrameMs)) +
                        " suppressed_frames=" + String(rfidLatchedSuppressedFrames);
        recordRfidStateDiagnostic("PRESENTATION_RELEASED", detail);
        rfidPresentationLatched = false;
        rfidLatchedUid = "";
        rfidLastValidFrameMs = 0;
        rfidLatchedSuppressedFrames = 0;
    }
}

void checkRfidCandidateTimeout() {
    uint32_t nowMs = millis();
    expireRfidPresentationIfQuiet(nowMs);

    if (rfidCandidateHits > 0 &&
        (uint32_t)(nowMs - rfidLastCandidateMs) > RFID_MAX_INTER_FRAME_MS) {
        resetRfidCandidate("candidate_timeout");
    }
}

void recordRfidUartNoise(uint32_t count, uint8_t lastByte) {
    String stamp;
    if (time(nullptr) > 1700000000) stamp = getTimestamp();
    else stamp = "uptime=" + String(millis() / 1000UL) + "s";

    char byteText[5];
    snprintf(byteText, sizeof(byteText), "0x%02X", lastByte);
    String entry = stamp + " | UART_BYTES_OUTSIDE_FRAME | count=" + String(count) +
                   " last_byte=" + String(byteText) + " (ignored; no STX)";
    rfidFrameHistory[rfidFrameHistoryNext] = entry;
    rfidFrameHistoryNext = (rfidFrameHistoryNext + 1) % RFID_FRAME_HISTORY_SIZE;
    if (rfidFrameHistoryCount < RFID_FRAME_HISTORY_SIZE) rfidFrameHistoryCount++;
}

bool isValidRawUid(const String &uid) {
    // Reader / ESP-NOW raw UID must be hexadecimal. Existing converter uses
    // the last 8 hex characters, so allow 8..11 characters for compatibility.
    if (uid.length() < 8 || uid.length() > 11) return false;
    for (size_t i = 0; i < uid.length(); ++i) {
        if (!isxdigit((unsigned char)uid[i])) return false;
    }
    return true;
}

void logInvalidUid(const String &rawUid, const char *reason) {
    invalidUidSuppressed++;
    unsigned long nowMs = millis();
    if (lastInvalidUidLogMs == 0 || nowMs - lastInvalidUidLogMs >= 30000UL) {
        String detail = "source=" + buzzerContext + " reason=" + String(reason ? reason : "invalid") +
                        " raw=" + rawUid.substring(0, 16) +
                        " suppressed=" + String(invalidUidSuppressed - 1);
        logCriticalEvent("RFID_INVALID_INPUT", detail);
        Serial.println("[RFID] Frame tidak valid: " + detail);
        lastInvalidUidLogMs = nowMs;
        invalidUidSuppressed = 0;
    }
}

// ============================================================
// ============================================================
// STRICT RFID UART FRAME PARSER
// Expected reader frame: STX, 10 ASCII HEX UID chars, 2 ASCII HEX XOR checksum chars, ETX.
// Example: 1A005F56E6F5 -> UID=1A005F56E6, checksum=F5.
// XOR(1A,00,5F,56,E6)=F5. Only the 10 UID characters are sent to EMS conversion.
// No UID whitelist/blacklist is applied.
// ============================================================
void finishRfidUartFrame(bool etxValid, const char *forcedReason) {
    if (!rfidUartFrameActive) return;

    rfidUartFrame[rfidUartStoredLength] = '\0';

    bool lengthValid = !rfidUartFrameOverflow &&
                       rfidUartTotalLength == RFID_UART_EXPECTED_FRAME_LEN;

    // Validate every stored character independently from the length check.
    bool hexValid = !rfidUartFrameOverflow;
    if (hexValid) {
        for (uint8_t i = 0; i < rfidUartStoredLength; ++i) {
            if (!isxdigit((unsigned char)rfidUartFrame[i])) {
                hexValid = false;
                break;
            }
        }
    }

    bool checksumValid = false;
    uint8_t calculatedChecksum = 0;
    uint8_t receivedChecksum = 0;
    if (lengthValid && hexValid) {
        for (uint8_t i = 0; i < RFID_UART_EXPECTED_UID_LEN; i += 2) {
            char pair[3] = { rfidUartFrame[i], rfidUartFrame[i + 1], '\0' };
            calculatedChecksum ^= (uint8_t)strtoul(pair, nullptr, 16);
        }
        char checksumPair[3] = {
            rfidUartFrame[RFID_UART_EXPECTED_UID_LEN],
            rfidUartFrame[RFID_UART_EXPECTED_UID_LEN + 1],
            '\0'
        };
        receivedChecksum = (uint8_t)strtoul(checksumPair, nullptr, 16);
        checksumValid = (calculatedChecksum == receivedChecksum);
    }

    bool frameValid = etxValid && forcedReason == nullptr &&
                      lengthValid && hexValid && checksumValid;
    const char *reason = forcedReason;
    if (reason == nullptr) {
        if (!etxValid) reason = "uart_missing_etx";
        else if (rfidUartFrameOverflow || rfidUartTotalLength != RFID_UART_EXPECTED_FRAME_LEN)
            reason = "uart_frame_length_not_12";
        else if (!hexValid) reason = "uart_frame_non_hex";
        else if (!checksumValid) reason = "uart_xor_checksum_mismatch";
        else reason = "uart_frame_unknown_error";
    }

    String safeRaw;
    String rawBytes;
    safeRaw.reserve(rfidUartStoredLength);
    rawBytes.reserve((size_t)rfidUartStoredLength * 3);
    for (uint8_t i = 0; i < rfidUartStoredLength; ++i) {
        unsigned char c = (unsigned char)rfidUartFrame[i];
        safeRaw += (c >= 0x20 && c <= 0x7E) ? (char)c : '?';
        if (i) rawBytes += ' ';
        char byteText[3];
        snprintf(byteText, sizeof(byteText), "%02X", c);
        rawBytes += byteText;
    }

    String uidHex = frameValid ? safeRaw.substring(0, RFID_UART_EXPECTED_UID_LEN) : String("");
    Serial.printf("[RFID_FRAME] stx=VALID etx=%s len=%u overflow=%s hex=%s checksum=%s calc=%02X received=%02X uid_hex=\"%s\" raw_ascii=\"%s\" raw_bytes=%s result=%s",
                  etxValid ? "VALID" : "MISSING",
                  (unsigned)rfidUartTotalLength,
                  rfidUartFrameOverflow ? "YES" : "NO",
                  hexValid ? "VALID" : "INVALID",
                  checksumValid ? "VALID" : "INVALID",
                  calculatedChecksum, receivedChecksum,
                  uidHex.c_str(), safeRaw.c_str(), rawBytes.c_str(),
                  frameValid ? "FRAME_VALID" : "REJECTED");
    if (!frameValid) Serial.printf(" reason=%s", reason);
    Serial.println();

    if (frameValid) {
        // Never dispatch the first valid frame directly. Require three matching
        // frames in cadence, then latch the presentation until reader silence.
        String rawUid = safeRaw.substring(0, RFID_UART_EXPECTED_UID_LEN);
        uint32_t nowMs = millis();
        expireRfidPresentationIfQuiet(nowMs);

        // Same tag is still being reported by the reader: count and suppress
        // further frames until a quiet gap marks the end of this presentation.
        if (rfidPresentationLatched && rawUid == rfidLatchedUid) {
            rfidLastValidFrameMs = nowMs;
            rfidLatchedSuppressedFrames++;
            if (rfidCandidateHits > 0) {
                resetRfidCandidate("latched_uid_seen_again");
            }
        } else {
            uint32_t deltaMs = 0;
            if (rfidCandidateHits == 0) {
                rfidCandidateUid = rawUid;
                rfidLastCandidateMs = nowMs;
                rfidCandidateHits = 1;
            } else {
                deltaMs = (uint32_t)(nowMs - rfidLastCandidateMs);
                if (rawUid != rfidCandidateUid) {
                    resetRfidCandidate("uid_changed");
                    rfidCandidateUid = rawUid;
                    rfidLastCandidateMs = nowMs;
                    rfidCandidateHits = 1;
                } else if (deltaMs < RFID_MIN_INTER_FRAME_MS) {
                    resetRfidCandidate("interval_too_short");
                    rfidCandidateUid = rawUid;
                    rfidLastCandidateMs = nowMs;
                    rfidCandidateHits = 1;
                } else if (deltaMs > RFID_MAX_INTER_FRAME_MS) {
                    resetRfidCandidate("interval_too_long");
                    rfidCandidateUid = rawUid;
                    rfidLastCandidateMs = nowMs;
                    rfidCandidateHits = 1;
                } else {
                    rfidCandidateHits++;
                    rfidLastCandidateMs = nowMs;
                }
            }

            rfidLastValidFrameMs = nowMs;

            if (rfidCandidateHits < RFID_REQUIRED_CONSECUTIVE_HITS) {
                char candidateStatus[20];
                snprintf(candidateStatus, sizeof(candidateStatus), "CANDIDATE_%u/3",
                         (unsigned)rfidCandidateHits);
                String detail = "uid=" + rawUid +
                                " hits=" + String(rfidCandidateHits) + "/3";
                if (deltaMs > 0) detail += " delta_ms=" + String(deltaMs);
                recordRfidFrameDiagnostic(etxValid, rfidUartTotalLength,
                                          rfidUartFrameOverflow, hexValid, checksumValid,
                                          candidateStatus, nullptr, safeRaw, rawBytes, detail);
            } else {
                String detail = "uid=" + rawUid + " hits=3/3";
                recordRfidFrameDiagnostic(etxValid, rfidUartTotalLength,
                                          rfidUartFrameOverflow, hexValid, checksumValid,
                                          "FRAME_CONFIRMED_DISPATCHED", nullptr,
                                          safeRaw, rawBytes, detail);

                // One dispatch per presentation. A new dispatch is possible only
                // after 500 ms without a valid reader frame, or after another UID
                // itself completes the three-frame confirmation sequence.
                rfidCandidateUid = "";
                rfidLastCandidateMs = 0;
                rfidCandidateHits = 0;
                rfidPresentationLatched = true;
                rfidLatchedUid = rawUid;
                rfidLastValidFrameMs = nowMs;
                rfidLatchedSuppressedFrames = 0;

                Serial.println("RFID lokal UID terverifikasi (3/3): " + rawUid);
                buzzerContext = "RFID_UART";
                processAttendance(rawUid);
                buzzerContext = "SYSTEM";
            }
        }
    } else {
        // A malformed frame breaks the required sequence.
        resetRfidCandidate("malformed_frame_reset");
        recordRfidFrameDiagnostic(etxValid, rfidUartTotalLength,
                                  rfidUartFrameOverflow, hexValid, checksumValid,
                                  "REJECTED", reason, safeRaw, rawBytes);
        buzzerContext = "RFID_UART";
        logInvalidUid(safeRaw, reason);
        buzzerContext = "SYSTEM";
    }

    rfidUartFrameActive = false;
    rfidUartFrameOverflow = false;
    rfidUartStoredLength = 0;
    rfidUartTotalLength = 0;
    rfidUartFrame[0] = '\0';
}

void handleRfidUartByte(uint8_t value) {
    if (value == 0x02) { // STX: begin a new frame.
        if (rfidUartFrameActive && rfidUartTotalLength > 0) {
            finishRfidUartFrame(false, "uart_nested_stx_missing_etx");
        }
        rfidUartFrameActive = true;
        rfidUartFrameOverflow = false;
        rfidUartStoredLength = 0;
        rfidUartTotalLength = 0;
        rfidUartFrame[0] = '\0';
        rfidUartLastByteMs = millis();
        return;
    }

    if (!rfidUartFrameActive) {
        // CR/LF are intentionally ignored. Any other stray byte, including ETX,
        // breaks a pending three-frame sequence.
        if (value != '\r' && value != '\n') {
            resetRfidCandidate(value == 0x03 ? "stray_etx_reset" : "uart_noise_reset");

            if (value == 0x03) {
                recordRfidStateDiagnostic("UART_STRAY_ETX", "byte=0x03 outside_frame");
            } else {
                rfidUartOutsideFrameBytes++;
                unsigned long nowMs = millis();
                if (lastRfidUartNoiseLogMs == 0 || nowMs - lastRfidUartNoiseLogMs >= 30000UL) {
                    Serial.printf("[RFID_UART] ignored bytes outside STX/ETX: count=%lu last=0x%02X\n",
                                  (unsigned long)rfidUartOutsideFrameBytes, value);
                    logCriticalEvent("RFID_UART_OUTSIDE_FRAME",
                                     "count=" + String(rfidUartOutsideFrameBytes) +
                                     " last_byte=0x" + String(value, HEX));
                    recordRfidUartNoise(rfidUartOutsideFrameBytes, value);
                    rfidUartOutsideFrameBytes = 0;
                    lastRfidUartNoiseLogMs = nowMs;
                }
            }
        }
        return;
    }

    rfidUartLastByteMs = millis();
    if (value == 0x03) { // ETX: finish and validate the entire frame.
        finishRfidUartFrame(true, nullptr);
        return;
    }

    if (rfidUartTotalLength < 0xFFFF) rfidUartTotalLength++;
    if (rfidUartStoredLength < RFID_UART_FRAME_MAX_STORED) {
        rfidUartFrame[rfidUartStoredLength++] = (char)value;
        rfidUartFrame[rfidUartStoredLength] = '\0';
    } else {
        rfidUartFrameOverflow = true;
    }
}

void checkRfidUartFrameTimeout() {
    if (rfidUartFrameActive &&
        (unsigned long)(millis() - rfidUartLastByteMs) >= RFID_UART_FRAME_TIMEOUT_MS) {
        finishRfidUartFrame(false, "uart_frame_timeout_missing_etx");
    }
}

void logApiFailure(const char *event, const String &detail) {
    String eventName = event ? String(event) : String("API_FAILURE");
    unsigned long nowMs = millis();
    if (lastApiFailureEvent != eventName || lastApiFailureLogMs == 0 ||
        nowMs - lastApiFailureLogMs >= 300000UL) {
        String fullDetail = detail;
        if (apiFailureSuppressed > 0) {
            fullDetail += " repeats_suppressed=" + String(apiFailureSuppressed);
        }
        logCriticalEvent(eventName.c_str(), fullDetail);
        lastApiFailureEvent = eventName;
        lastApiFailureLogMs = nowMs;
        apiFailureSuppressed = 0;
    } else {
        apiFailureSuppressed++;
    }
}

void logApiSuccess(uint32_t recordCount) {
    unsigned long nowMs = millis();
    if (lastApiSuccessLogMs == 0 || nowMs - lastApiSuccessLogMs >= 3600000UL) {
        String detail = "records_current=" + String(recordCount);
        if (apiSuccessBatchesSuppressed > 0) {
            detail += " batches_since_previous=" + String(apiSuccessBatchesSuppressed);
            detail += " records_since_previous=" + String(apiSuccessRecordsSuppressed);
        }
        logCriticalEvent("API_BATCH_ACCEPTED", detail);
        lastApiSuccessLogMs = nowMs;
        apiSuccessBatchesSuppressed = 0;
        apiSuccessRecordsSuppressed = 0;
    } else {
        apiSuccessBatchesSuppressed++;
        apiSuccessRecordsSuppressed += recordCount;
    }
}

void playMelody(const int melody[], const int durations[], int size) {
    for (int i = 0; i < size; i++) {
        int noteDuration = 1000 / durations[i];
        tone(BUZZER_PIN, melody[i], noteDuration);
        delay((uint32_t)(noteDuration * 1.12f));
        noTone(BUZZER_PIN);
    }
}

// Short original 8-bit / retro-platformer style motifs (not a copied game melody).
// Each sound is roughly 0.35-0.65 seconds to remain distinctive without being long.
void soundBootReady() {
    recordBuzzerDiagnostic("BOOT_READY", "BOOT");
    const int mel[] = { NOTE_E5, NOTE_G5, NOTE_C6, NOTE_G5 };
    const int dur[] = { 12, 12, 10, 6 };
    playMelody(mel, dur, 4);
}

void soundBootNoAP() {
    recordBuzzerDiagnostic("BOOT_NO_AP", "BOOT");
    const int mel[] = { NOTE_G5, NOTE_D5, NOTE_C5 };
    const int dur[] = { 12, 12, 6 };
    playMelody(mel, dur, 3);
}

void soundBootFailed() {
    recordBuzzerDiagnostic("BOOT_FAILED", "BOOT");
    const int mel[] = { NOTE_E5, NOTE_C5, NOTE_E5, NOTE_C5, NOTE_C4 };
    const int dur[] = { 14, 14, 14, 14, 6 };
    playMelody(mel, dur, 5);
}

void soundTapSuccess() {
    recordBuzzerDiagnostic("TAP_SUCCESS", buzzerContext + " uid=" + lastUID);
    const int mel[] = { NOTE_C5, NOTE_E5, NOTE_G5, NOTE_C6 };
    const int dur[] = { 14, 14, 12, 8 };
    playMelody(mel, dur, 4);
}

void soundTapLate() {
    recordBuzzerDiagnostic("TAP_LATE", buzzerContext + " uid=" + lastUID);
    const int mel[] = { NOTE_G5, NOTE_E5, NOTE_G5, NOTE_E5 };
    const int dur[] = { 14, 14, 14, 8 };
    playMelody(mel, dur, 4);
}

void soundTapHome() {
    recordBuzzerDiagnostic("TAP_HOME", buzzerContext + " uid=" + lastUID);
    const int mel[] = { NOTE_C6, NOTE_G5, NOTE_E5 };
    const int dur[] = { 12, 12, 8 };
    playMelody(mel, dur, 3);
}

void soundTapFailed() {
    recordBuzzerDiagnostic("TAP_FAILED", buzzerContext);
    tone(BUZZER_PIN, 220, 110);
    delay(135);
    noTone(BUZZER_PIN);
    delay(55);
    tone(BUZZER_PIN, 180, 170);
    delay(190);
    noTone(BUZZER_PIN);
}

void soundApiSuccess() {
    recordBuzzerDiagnostic("API_SUCCESS", "API");
    const int mel[] = { NOTE_C5, NOTE_E5, NOTE_G5, NOTE_C6 };
    const int dur[] = { 14, 14, 12, 8 };
    playMelody(mel, dur, 4);
}

void soundApiFailed() {
    recordBuzzerDiagnostic("API_FAILED", "API");
    const int mel[] = { NOTE_E5, NOTE_C5, 220 };
    const int dur[] = { 12, 12, 5 };
    playMelody(mel, dur, 3);
}

void soundQueueFull() {
    recordBuzzerDiagnostic("QUEUE_FULL", "QUEUE");
    const int mel[] = { NOTE_C5, 220, NOTE_C5 };
    const int dur[] = { 10, 10, 5 };
    playMelody(mel, dur, 3);
}

void soundWifiLost() {
    recordBuzzerDiagnostic("WIFI_LOST", "WIFI");
    const int mel[] = { NOTE_G4, NOTE_E4, NOTE_C4 };
    const int dur[] = { 10, 10, 6 };
    playMelody(mel, dur, 3);
}

void soundWifiRestored() {
    recordBuzzerDiagnostic("WIFI_RESTORED", "WIFI");
    const int mel[] = { NOTE_C4, NOTE_E4, NOTE_G4, NOTE_C5 };
    const int dur[] = { 14, 14, 12, 8 };
    playMelody(mel, dur, 4);
}

// ============================================================
// SECURITY / PERSISTENCE HELPERS
// ============================================================
String htmlEscape(const String &value) {
    String out; out.reserve(value.length() + 16);
    for (size_t i=0; i<value.length(); ++i) {
        switch (value[i]) {
            case '&': out += "&amp;"; break;
            case '<': out += "&lt;"; break;
            case '>': out += "&gt;"; break;
            case '\"': out += "&quot;"; break;
            case '\'': out += "&#39;"; break;
            default: out += value[i]; break;
        }
    }
    return out;
}

const char *resetReasonName(esp_reset_reason_t reason) {
    switch (reason) {
        case ESP_RST_POWERON: return "POWERON";
        case ESP_RST_EXT: return "EXTERNAL_RESET";
        case ESP_RST_SW: return "SOFTWARE_RESET";
        case ESP_RST_PANIC: return "PANIC";
        case ESP_RST_INT_WDT: return "INTERRUPT_WATCHDOG";
        case ESP_RST_TASK_WDT: return "TASK_WATCHDOG";
        case ESP_RST_WDT: return "WATCHDOG";
        case ESP_RST_DEEPSLEEP: return "DEEP_SLEEP";
        case ESP_RST_BROWNOUT: return "BROWNOUT";
        case ESP_RST_SDIO: return "SDIO_RESET";
        default: return "UNKNOWN";
    }
}

// Rotasi berdasarkan 24 jam sejak waktu valid pertama kali tercatat.
// Penanda rotasi disimpan di namespace NVS terpisah agar Reset Config tidak menghapusnya.
void rotateCriticalLogIfNeeded() {
    if (!queueStorageReady) return;

    time_t now = time(nullptr);
    if (now < 1700000000) return; // Jangan rotasi sebelum NTP/waktu valid.

    preferences.begin("critlog", false);
    uint32_t lastRotation = preferences.getUInt("rot_epoch", 0);

    if (lastRotation == 0) {
        preferences.putUInt("rot_epoch", (uint32_t)now);
    } else if ((uint32_t)now >= lastRotation &&
               ((uint32_t)now - lastRotation) >= 86400UL) {
        File logFile = LittleFS.open(CRITICAL_LOG_FILE, "w");
        if (logFile) {
            logFile.close();
            preferences.putUInt("rot_epoch", (uint32_t)now);
        }
    }
    preferences.end();
}

// Dipanggil hanya dari setup/loop/handler web, bukan dari callback WiFi.
// Event log tidak boleh mengambil ruang cadangan yang disiapkan untuk absensi.
void logCriticalEvent(const char *event, const String &detail) {
    if (!queueStorageReady || event == nullptr) return;

    rotateCriticalLogIfNeeded();

    String line;
    time_t now = time(nullptr);
    if (now >= 1700000000) {
        line = getTimestamp();
    } else {
        line = "TIME_UNSYNCED uptime=" + String(millis() / 1000UL) + "s";
    }

    line += " | ";
    line += event;
    if (detail.length() > 0) {
        String safeDetail = detail;
        safeDetail.replace("\r", " ");
        safeDetail.replace("\n", " ");
        if (safeDetail.length() > 120) safeDetail = safeDetail.substring(0, 120);
        line += " | ";
        line += safeDetail;
    }
    line += '\n';

    File existing = LittleFS.open(CRITICAL_LOG_FILE, "r");
    size_t currentSize = existing ? existing.size() : 0;
    if (existing) existing.close();

    if (currentSize + line.length() > CRITICAL_LOG_MAX_BYTES) {
        Serial.println("[EVENTLOG] Batas 4 KB tercapai; log ditahan sampai rotasi 24 jam.");
        return;
    }

    uint32_t totalBytes = LittleFS.totalBytes();
    uint32_t usedBytes = LittleFS.usedBytes();
    uint32_t freeBytes = (totalBytes > usedBytes) ? (totalBytes - usedBytes) : 0;
    // Sisakan 20 KB untuk antrean, ditambah satu blok alokasi LittleFS dan metadata.
    if (freeBytes < CRITICAL_LOG_FREE_RESERVE_BYTES + 8192UL + line.length() + 256UL) {
        Serial.println("[EVENTLOG] Log dilewati agar ruang LittleFS antrean absensi tetap tersedia.");
        return;
    }

    File logFile = LittleFS.open(CRITICAL_LOG_FILE, "a");
    if (!logFile) {
        Serial.println("[EVENTLOG] Gagal membuka file critical.log.");
        return;
    }
    size_t written = logFile.print(line);
    logFile.flush();
    logFile.close();
    if (written != line.length()) {
        Serial.println("[EVENTLOG] Penulisan log tidak lengkap.");
    }
}

void handleCriticalEventsPage() {
    if (!isAuth()) {
        server.sendHeader("Location", "/");
        server.send(302, "text/plain", "");
        return;
    }

    rotateCriticalLogIfNeeded();

    String contents;
    size_t fileSize = 0;
    File logFile = LittleFS.open(CRITICAL_LOG_FILE, "r");
    if (logFile) {
        fileSize = logFile.size();
        contents = logFile.readString();
        logFile.close();
    }
    if (contents.length() == 0) contents = "Belum ada critical event yang tercatat.\n";

    String buzzerContents;
    if (buzzerHistoryCount == 0) {
        buzzerContents = "Belum ada bunyi sejak boot terakhir.\n";
    } else {
        uint8_t first = (buzzerHistoryNext + BUZZER_HISTORY_SIZE - buzzerHistoryCount) % BUZZER_HISTORY_SIZE;
        for (uint8_t i = 0; i < buzzerHistoryCount; ++i) {
            uint8_t idx = (first + i) % BUZZER_HISTORY_SIZE;
            buzzerContents += buzzerHistory[idx] + "\n";
        }
    }

    String rfidFrameContents;
    if (rfidFrameHistoryCount == 0) {
        rfidFrameContents = "Belum ada frame UART sejak boot terakhir.\n";
    } else {
        uint8_t firstFrame = (rfidFrameHistoryNext + RFID_FRAME_HISTORY_SIZE - rfidFrameHistoryCount) % RFID_FRAME_HISTORY_SIZE;
        for (uint8_t i = 0; i < rfidFrameHistoryCount; ++i) {
            uint8_t idx = (firstFrame + i) % RFID_FRAME_HISTORY_SIZE;
            rfidFrameContents += rfidFrameHistory[idx] + "\n";
        }
    }

    String html =
        "<!DOCTYPE html><html><head><meta charset='UTF-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        "<title>Critical Event Log</title>"
        "<style>body{font-family:Arial;background:#f0f4f8;padding:18px;margin:0;color:#243447;}"
        ".box{max-width:760px;margin:auto;background:white;padding:22px;border-radius:14px;box-shadow:0 4px 18px rgba(0,0,0,.08);}"
        "pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#101820;color:#d7f7df;padding:14px;border-radius:8px;font-size:12px;line-height:1.6;max-height:65vh;overflow:auto;}"
        ".info{background:#fff3cd;padding:11px;border-radius:7px;font-size:12px;line-height:1.5;}a{display:inline-block;margin:8px 8px 0 0;padding:10px 14px;background:#1769aa;color:white;text-decoration:none;border-radius:7px;}"
        "</style></head><body><div class='box'><h2>Critical Event Log</h2>"
        "<div class='info'>Maksimum 4 KB. Rotasi setiap 24 jam bila waktu sudah valid. Sistem menjaga cadangan minimal 20 KB untuk antrean absensi. Jika ruang cadangan hampir habis, pencatatan event otomatis dilewati.</div>"
        "<p>Ukuran log: " + String(fileSize) + " / 4096 byte</p>"
        "<h3>Diagnostik Buzzer (10 kejadian terakhir, RAM)</h3>"
        "<div class='info'>Riwayat ini tidak menulis flash dan akan mulai kosong setelah restart. Tap masuk/telat/pulang hanya tercatat di sini, bukan di Critical Event Log.</div>"
        "<pre>" + htmlEscape(buzzerContents) + "</pre>"
        "<h3>Diagnostik RFID UART (10 frame / gangguan terakhir, RAM)</h3>"
        "<div class='info'>Menampilkan frame mentah dan byte yang tiba di luar frame dari reader lokal. Frame valid harus STX + tepat 10 karakter HEX + ETX. Frame rusak tidak masuk antrean dan tidak memicu buzzer. Riwayat hilang saat restart; tidak memakai ruang LittleFS.</div>"
        "<pre>" + htmlEscape(rfidFrameContents) + "</pre>"
        "<h3>Critical Event Log (LittleFS)</h3>"
        "<pre>" + htmlEscape(contents) + "</pre>"
        "<a href='/events'>Refresh</a><a href='/config'>Kembali ke Config</a>"
        "</div></body></html>";

    server.send(200, "text/html", html);
}

// ============================================================
// MANUAL ATTENDANCE QUEUE RELEASE (ADMIN ONLY)
// Group by RFID so school admin can remove only known-invalid cards.
// Valid records for other RFID cards remain untouched.
// ============================================================
void handleQueuePage() {
    if (!isAuth()) {
        server.sendHeader("Location", "/");
        server.send(302, "text/plain", "");
        return;
    }

    static char uniqueRFID[MAX_QUEUE][12];  // Avoid large temporary arrays on loopTask stack
    static int uniqueCount[MAX_QUEUE];
    memset(uniqueRFID, 0, sizeof(uniqueRFID));
    memset(uniqueCount, 0, sizeof(uniqueCount));
    int uniqueTotal = 0;

    for (int i = 0; i < queueCount; ++i) {
        int found = -1;
        for (int j = 0; j < uniqueTotal; ++j) {
            if (strcmp(uniqueRFID[j], queueItems[i].rfid) == 0) {
                found = j;
                break;
            }
        }
        if (found >= 0) {
            uniqueCount[found]++;
        } else if (uniqueTotal < MAX_QUEUE) {
            strlcpy(uniqueRFID[uniqueTotal], queueItems[i].rfid, sizeof(uniqueRFID[uniqueTotal]));
            uniqueCount[uniqueTotal] = 1;
            uniqueTotal++;
        }
    }

    int espNowPending = (espNowRxQueue != nullptr)
        ? (int)uxQueueMessagesWaiting(espNowRxQueue) : 0;

    String html =
        "<!DOCTYPE html><html><head><meta charset='UTF-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        "<title>Kelola Antrean Absensi</title>"
        "<style>body{font-family:Arial;background:#f0f4f8;padding:18px;margin:0;color:#243447;}"
        ".box{max-width:760px;margin:auto;background:white;padding:22px;border-radius:14px;box-shadow:0 4px 18px rgba(0,0,0,.08);}"
        ".info{background:#fff3cd;padding:12px;border-radius:8px;font-size:13px;line-height:1.5;margin:12px 0;}"
        ".ok{background:#e7f6ec;padding:12px;border-radius:8px;font-size:13px;margin:12px 0;}"
        "table{width:100%;border-collapse:collapse;margin-top:14px;}th,td{padding:11px 8px;border-bottom:1px solid #e5e7eb;text-align:left;font-size:14px;}th{background:#f7f9fb;}"
        ".uid{font-family:monospace;font-weight:bold;}button{border:0;border-radius:7px;padding:10px 12px;background:#dc3545;color:white;font-weight:bold;cursor:pointer;}"
        "a{display:inline-block;margin:10px 8px 0 0;padding:10px 14px;background:#1769aa;color:white;text-decoration:none;border-radius:7px;}"
        ".muted{color:#667085;font-size:12px;}</style></head><body><div class='box'>"
        "<h2>Kelola Antrean Absensi</h2>"
        "<p><b>Antrean tersimpan:</b> " + String(queueCount) + " record</p>";

    html +=
        "<div class='info'><b>Perhatian:</b> Lepaskan hanya UID yang sudah dipastikan tidak terdaftar / ditolak di EMS."
        " Tindakan ini menghapus seluruh record lokal untuk UID yang dipilih dan tidak bisa dibatalkan."
        " UID lain yang valid tetap dipertahankan. Jika kartu yang sama ditap lagi, data baru akan masuk antrean kembali. Ini bukan tombol bypass OTA.</div>";

    if (queueCount == 0) {
        html += "<div class='ok'>Tidak ada record antrean absensi tersimpan.</div>";
    } else {
        html += "<table><tr><th>RFID / UID</th><th>Jumlah</th><th>Tindakan</th></tr>";
        for (int i = 0; i < uniqueTotal; ++i) {
            String uid = String(uniqueRFID[i]);
            html += "<tr><td class='uid'>" + htmlEscape(uid) + "</td><td>" + String(uniqueCount[i]) +
                    " record</td><td><form method='POST' action='/queue/release' "
                    "onsubmit=\"return confirm('Hapus '+" + String(uniqueCount[i]) +
                    "+' record untuk RFID " + htmlEscape(uid) + " dari antrean lokal? Tindakan tidak bisa dibatalkan.');\">";
            html += "<input type='hidden' name='rfid' value='" + htmlEscape(uid) + "'>"
                    "<button type='submit'>Lepaskan UID ini</button></form></td></tr>";
        }
        html += "</table>";
    }

    if (espNowPending > 0) {
        html += "<div class='info'>Masih ada " + String(espNowPending) +
                " data menunggu diproses dari ESP-NOW. Data tersebut belum bisa dilepas dari daftar ini. Tunggu sebentar lalu refresh.</div>";
    }

    html += "<p class='muted'>OTA tetap terkunci selama masih ada antrean tersimpan atau data ESP-NOW yang belum diproses.</p>"
            "<a href='/queue'>Refresh</a><a href='/config'>Kembali ke Config</a><a href='/ota'>Halaman OTA</a>"
            "</div></body></html>";

    server.send(200, "text/html", html);
}

void handleQueueRelease() {
    if (!isAuth()) {
        server.send(401, "text/plain", "Unauthorized");
        return;
    }

    String targetUID = server.arg("rfid");
    targetUID.trim();
    if (targetUID.length() == 0 || targetUID.length() >= sizeof(queueItems[0].rfid)) {
        server.send(400, "text/plain", "RFID tidak valid");
        return;
    }
    for (size_t i = 0; i < targetUID.length(); ++i) {
        if (targetUID[i] < '0' || targetUID[i] > '9') {
            server.send(400, "text/plain", "Format RFID tidak valid");
            return;
        }
    }

    static QueueItem backup[MAX_QUEUE];  // 3.2 KB: keep this off the loopTask stack
    int previousCount = queueCount;
    memcpy(backup, queueItems, sizeof(queueItems));

    int writeIndex = 0;
    int removedCount = 0;
    for (int i = 0; i < previousCount; ++i) {
        if (targetUID.equals(queueItems[i].rfid)) {
            removedCount++;
            continue;
        }
        if (writeIndex != i) queueItems[writeIndex] = queueItems[i];
        writeIndex++;
    }

    if (removedCount == 0) {
        server.sendHeader("Location", "/queue");
        server.send(303, "text/plain", "UID tidak ditemukan dalam antrean");
        return;
    }

    queueCount = writeIndex;
    if (!saveQueueToFlash()) {
        queueCount = previousCount;
        memcpy(queueItems, backup, sizeof(queueItems));
        server.send(500, "text/plain", "Gagal menyimpan perubahan. Antrean lama dipulihkan; tidak ada data yang dilepas.");
        return;
    }

    logCriticalEvent("QUEUE_MANUAL_RELEASE",
                     "RFID=" + targetUID + " removed=" + String(removedCount) + " admin_dashboard");
    Serial.printf("[QUEUE] Admin melepas %d record untuk RFID %s; sisa %d\n",
                  removedCount, targetUID.c_str(), queueCount);

    server.sendHeader("Location", "/queue");
    server.send(303, "text/plain", "Antrean diperbarui");
}

bool validHttpsUrl(const String &url) {
    if (!url.startsWith("https://") || url.length() > 240) return false;
    if (url.indexOf('@') >= 0 || url.indexOf(' ') >= 0 || url.indexOf('\\') >= 0) return false;
    return url.length() > 8;
}

void ensureProvisioningCredentials() {
    // Preserve custom admin passwords. Only migrate the legacy generated pattern
    // to the private default supplied in secrets.h.
    if (ADMIN_PASSWORD.startsWith("Adm-") && ADMIN_PASSWORD.length() == 17) {
        ADMIN_PASSWORD = RFID_DEFAULT_ADMIN_PASSWORD;
        preferences.begin("myapp", false);
        preferences.putString("admin_password", ADMIN_PASSWORD);
        preferences.end();
        Serial.println("[SECURITY] Legacy provisioning password migrated to local default.");
    }

    // Never print AP credentials to Serial or expose them in the web UI.
    Serial.println("[SETUP] AP password loaded from local secrets.h (value hidden).");
}

bool saveQueueToFlash() {
    if (!queueStorageReady) return false;
    static StaticJsonDocument<12288> doc;  // Keep large JSON pool off loopTask stack
    doc.clear();
    JsonArray arr = doc.to<JsonArray>();
    for (int i=0; i<queueCount; ++i) {
        JsonObject o = arr.createNestedObject();
        o["rfid"] = queueItems[i].rfid;
        o["timestamp"] = queueItems[i].timestamp;
    }
    File f = LittleFS.open("/attendance.tmp", "w");
    if (!f) return false;
    bool ok = serializeJson(doc, f) > 0;
    f.flush(); f.close();
    if (!ok) { LittleFS.remove("/attendance.tmp"); return false; }
    LittleFS.remove("/attendance.bak");
    if (LittleFS.exists(QUEUE_FILE) && !LittleFS.rename(QUEUE_FILE, "/attendance.bak")) {
        LittleFS.remove("/attendance.tmp"); return false;
    }
    if (!LittleFS.rename("/attendance.tmp", QUEUE_FILE)) {
        if (LittleFS.exists("/attendance.bak")) LittleFS.rename("/attendance.bak", QUEUE_FILE);
        LittleFS.remove("/attendance.tmp"); return false;
    }
    LittleFS.remove("/attendance.bak");
    return true;
}

void loadQueueFromFlash() {
    queueCount = 0;
    if (!queueStorageReady) return;
    if (!LittleFS.exists(QUEUE_FILE) && LittleFS.exists("/attendance.bak")) LittleFS.rename("/attendance.bak", QUEUE_FILE);
    if (!LittleFS.exists(QUEUE_FILE)) return;
    File f = LittleFS.open(QUEUE_FILE, "r");
    if (!f) return;
    static StaticJsonDocument<12288> doc;  // Keep large JSON pool off loopTask stack
    doc.clear();
    DeserializationError err = deserializeJson(doc, f); f.close();
    if (err || !doc.is<JsonArray>()) {
        Serial.println("[QUEUE] File antrean rusak; file diamankan sebagai backup");
        LittleFS.rename(QUEUE_FILE, "/attendance.corrupt.json");
        return;
    }
    for (JsonObject o : doc.as<JsonArray>()) {
        if (queueCount >= MAX_QUEUE) break;
        const char *rfid = o["rfid"] | "";
        const char *ts = o["timestamp"] | "";
        if (!rfid[0] || strlen(rfid) >= sizeof(queueItems[0].rfid) || strlen(ts) >= sizeof(queueItems[0].timestamp)) continue;
        strlcpy(queueItems[queueCount].rfid, rfid, sizeof(queueItems[queueCount].rfid));
        strlcpy(queueItems[queueCount].timestamp, ts, sizeof(queueItems[queueCount].timestamp));
        queueCount++;
    }
    Serial.printf("[QUEUE] %d absensi dipulihkan dari flash\n", queueCount);
}

// ============================================================
// LOAD / SAVE CONFIG
// ============================================================
void loadConfig() {
    preferences.begin("myapp", true);
    WIFI_SSID = preferences.getString("wifi_ssid", "");
    WIFI_PASS = preferences.getString("wifi_pass", "");
    API_URL = preferences.getString("api_url", API_URL);
    DEVICE_ID = preferences.getString("device_id", "");
    SECRET_CODE = preferences.getString("secret_code", "");
    SCHOOL_NAME = preferences.getString("school_name", "UI DIGITAL");
    ADMIN_PASSWORD = preferences.getString("admin_password", RFID_DEFAULT_ADMIN_PASSWORD);
    if (ADMIN_PASSWORD.length() == 0) ADMIN_PASSWORD = RFID_DEFAULT_ADMIN_PASSWORD;
    TELEGRAM_TOKEN = preferences.getString("tg_tok", "");
    TELEGRAM_CHATIDS = preferences.getString("tg_ids", "");
    TELEGRAM_ENABLED = preferences.getBool("tg_en", true);
        // Baca interval heartbeat dalam hitungan menit (default 30)
    int hbMins = preferences.getInt("hb_int", 30);
    HEARTBEAT_INTERVAL = (unsigned long)hbMins * 60000UL; 
    preferences.end();
}

void saveConfig(const String &ssid, const String &pass, const String &api,
                const String &dev, const String &secret,
                const String &tgToken, const String &tgIds,
                const String &school, const String &adminPass,
                bool tgEnabled, int hbMins) {
    preferences.begin("myapp", false);
    preferences.putString("wifi_ssid", ssid);
    preferences.putString("wifi_pass", pass);
    preferences.putString("api_url", api);
    preferences.putString("device_id", dev);
    preferences.putString("secret_code", secret);
    preferences.putString("school_name", school);
    
    if (adminPass.length() > 0) preferences.putString("admin_password", adminPass);
    
    preferences.putString("tg_tok", tgToken);
    preferences.putString("tg_ids", tgIds);
    preferences.putBool("tg_en", tgEnabled);
    preferences.putInt("hb_int", hbMins);
    
    preferences.end();
}

// ============================================================
// NTP / RETAINED RTC CLOCK
// ============================================================
void ntpSyncNotification(struct timeval *tv) {
    // SNTP callback runs outside loop(); only set a flag here.
    (void)tv;
    flagNtpSyncCompleted = true;
}

void saveLastNtpSyncEpoch() {
    time_t now = time(nullptr);
    if (now <= 1700000000) return;
    lastNtpSyncEpoch = (uint32_t)now;
    preferences.begin("timecfg", false);
    preferences.putUInt("ntp_epoch", lastNtpSyncEpoch);
    preferences.end();
}

void startNtpClient() {
    if (WiFi.status() != WL_CONNECTED || ntpClientStarted) return;
    esp_sntp_set_time_sync_notification_cb(ntpSyncNotification);
    static String routerNtpServer = WiFi.gatewayIP().toString();
    configTime(7 * 3600, 0, "pool.ntp.org", "time.nist.gov", routerNtpServer.c_str());
    // Keep SNTP refreshing in the background every six hours once started.
    esp_sntp_set_sync_interval(6UL * 60UL * 60UL * 1000UL);
    ntpClientStarted = true;
}

// ============================================================
// TIMESTAMP
// ============================================================
String getTimestamp() {
    time_t now = time(nullptr);
    struct tm timeInfo = {};
    localtime_r(&now, &timeInfo);
    char buffer[20];
    strftime(buffer, sizeof(buffer), "%Y-%m-%d %H:%M:%S", &timeInfo);
    return String(buffer);
}

bool ensureTimeSynced() {
    if (time(nullptr) > 1700000000) {
        ntpSynced = true;
        return true;
    }
    struct tm timeInfo = {};
    ntpSynced = getLocalTime(&timeInfo, 1500);
    if (!ntpSynced || time(nullptr) <= 1700000000) {
        ntpSynced = false;
        Serial.println("HTTPS ditunda: waktu belum sinkron NTP");
        return false;
    }
    return true;
}

// ============================================================
// TELEGRAM SEND (detail status per chat)
// ============================================================
TgStatus sendTelegramToChatDetailed(const String &chatId, const String &message, String &errDetail) {
    errDetail = "";
    if (WiFi.status() != WL_CONNECTED) return TG_NO_WIFI;
    if (TELEGRAM_TOKEN.length() == 0 || chatId.length() == 0) return TG_NOT_CONFIGURED;
    if (!ensureTimeSynced()) return TG_NO_NTP;

    String url = "https://api.telegram.org/bot" + TELEGRAM_TOKEN + "/sendMessage";

    for (int attempt = 0; attempt < 3; attempt++) {
        HTTPClient http;
        http.useBuiltinCACertBundle();
        http.setConnectTimeout(15000);
        http.setTimeout(20000);

        if (!http.begin(url)) {
            errDetail = "HTTP begin gagal";
            return TG_NETWORK_ERROR;
        }
        http.addHeader("Content-Type", "application/json");

        StaticJsonDocument<1024> doc;
        doc["chat_id"] = chatId;
        doc["text"] = message;
        doc["parse_mode"] = "HTML";

        String payload;
        serializeJson(doc, payload);
        int httpCode = http.POST(payload);

        String response;
        if (httpCode > 0) response = http.getString();
        http.end();

        if (httpCode == 200) return TG_OK;

        if (httpCode == 429 && attempt < 2) {
            delay(3000);
            continue;
        }
        if (httpCode == 401 || httpCode == 404) {
            errDetail = String(httpCode) + " — token bot salah / di-revoke / dihapus";
            return TG_INVALID_TOKEN;
        }
        if (httpCode == 403) {
            errDetail = "403 — bot diblokir user / bukan member grup";
            return TG_BOT_BLOCKED;
        }
        if (httpCode == 400) {
            if (response.indexOf("chat not found") >= 0) {
                errDetail = "Chat ID tidak ditemukan — cek angka / bot belum di-/start";
                return TG_BAD_CHAT_ID;
            }
            if (response.indexOf("bot was blocked") >= 0) {
                errDetail = "Bot diblokir user";
                return TG_BOT_BLOCKED;
            }
            errDetail = "400 — " + response.substring(0, 80);
            return TG_BAD_CHAT_ID;
        }
        if (httpCode == 429) {
            errDetail = "Rate limit — sudah 3x coba";
            return TG_RATE_LIMIT;
        }
        if (httpCode < 0) {
            errDetail = "Network: " + http.errorToString(httpCode);
            return TG_NETWORK_ERROR;
        }
        if (httpCode >= 500) {
            errDetail = "Server Telegram " + String(httpCode);
            return TG_SERVER_ERROR;
        }
        errDetail = "HTTP " + String(httpCode);
        return TG_UNKNOWN_ERROR;
    }
    errDetail = "Gagal setelah 3 percobaan";
    return TG_UNKNOWN_ERROR;
}

bool sendTelegramToChat(String chatId, String message) {
    String err;
    return sendTelegramToChatDetailed(chatId, message, err) == TG_OK;
}

int countChatIds(const String &ids) {
    if (ids.length() == 0) return 0;
    int count = 1;
    for (size_t i = 0; i < ids.length(); i++) {
        if (ids[i] == ',') count++;
    }
    return count;
}

bool sendTelegram(String message) {
    if (!TELEGRAM_ENABLED) { lastTgStatus = TG_DISABLED; return false; }
    if (TELEGRAM_TOKEN.length() == 0 || TELEGRAM_CHATIDS.length() == 0) {
        lastTgStatus = TG_NOT_CONFIGURED;
        return false;
    }
    if (WiFi.status() != WL_CONNECTED) { lastTgStatus = TG_NO_WIFI; return false; }
    if (!ensureTimeSynced()) { lastTgStatus = TG_NO_NTP; return false; }

    lastTgAttempt = millis();
    bool anySuccess = false;
    bool allSuccess = true;
    String lastErr = "";
    TgStatus worstStatus = TG_OK;

    int start = 0;
    while (start < (int)TELEGRAM_CHATIDS.length()) {
        int comma = TELEGRAM_CHATIDS.indexOf(',', start);
        if (comma < 0) comma = TELEGRAM_CHATIDS.length();
        String chatId = TELEGRAM_CHATIDS.substring(start, comma);
        chatId.trim();
        start = comma + 1;
        if (chatId.length() == 0) continue;

        String err;
        TgStatus st = sendTelegramToChatDetailed(chatId, message, err);

        if (st == TG_OK) {
            anySuccess = true;
            tgSuccessCount++;
            Serial.printf("Telegram -> %s OK\n", chatId.c_str());
        } else {
            allSuccess = false;
            tgFailCount++;
            if (worstStatus == TG_OK) worstStatus = st;
            lastErr = "Chat " + chatId + ": " + err;
            Serial.printf("Telegram -> %s GAGAL: %s\n", chatId.c_str(), err.c_str());
        }
        if (start < (int)TELEGRAM_CHATIDS.length()) delay(1000);
    }

    if (anySuccess) {
        lastTgSuccess = millis();
        lastTgStatus = allSuccess ? TG_OK : worstStatus;
        lastTgErrorDetail = allSuccess ? "" : lastErr;
    } else {
        lastTgStatus = worstStatus;
        lastTgErrorDetail = lastErr;
    }
    return allSuccess;
}

// ============================================================
// TELEGRAM NOTIFICATIONS
// ============================================================
void notifyOnline() {
    String msg = "🟢 <b>ESP32 ONLINE</b>\n\n";
    msg += "🏫 Sekolah: <b>" + SCHOOL_NAME + "</b>\n";
    msg += "📟 Device: <code>" + DEVICE_ID + "</code>\n";
    msg += "📡 SSID: <code>" + WiFi.SSID() + "</code>\n";
    msg += "🌐 IP: <code>" + WiFi.localIP().toString() + "</code>\n";
    msg += "📶 RSSI: " + String(WiFi.RSSI()) + " dBm\n";
    msg += "⏰ " + getTimestamp();
    sendTelegram(msg);
}

void notifyWifiLost() {
    String msg = "🔴 <b>WiFi TERPUTUS</b>\n\n";
    msg += "📟 Device: <code>" + DEVICE_ID + "</code>\n";
    msg += "📡 SSID: <code>" + WIFI_SSID + "</code>\n";
    msg += "⏰ " + getTimestamp();
    sendTelegram(msg);
}

void notifyWifiRestored() {
    String msg = "🟢 <b>WiFi PULIH</b>\n\n";
    msg += "📟 Device: <code>" + DEVICE_ID + "</code>\n";
    msg += "🌐 IP: <code>" + WiFi.localIP().toString() + "</code>\n";
    msg += "⏰ " + getTimestamp();
    sendTelegram(msg);
}

void notifyHeartbeat() {
    unsigned long uptime = millis() / 1000UL;
    String msg = "💚 <b>HEARTBEAT</b>\n\n";
    msg += "📟 Device: <code>" + DEVICE_ID + "</code>\n";
    msg += "🌐 IP: <code>" + WiFi.localIP().toString() + "</code>\n";
    msg += "📦 Queue: " + String(queueCount) + " item\n";
    msg += "⏱️ Uptime: " + String(uptime / 3600) + "h " + String((uptime % 3600) / 60) + "m\n";
    msg += "⏰ " + getTimestamp();
    sendTelegram(msg);
}

// ============================================================
// AUTH
// ============================================================
bool isAuth() {
    if (sessionToken.length() == 0 || millis() - sessionCreatedAt > SESSION_TTL_MS) {
        sessionToken = ""; sessionCreatedAt = 0; return false;
    }
    if (!server.hasHeader("Cookie")) return false;
    String cookie = server.header("Cookie");
    String needle = "session=" + sessionToken;
    int at = cookie.indexOf(needle);
    if (at < 0) return false;
    int end = at + needle.length();
    return end == cookie.length() || cookie[end] == ';';
}

void handleLogin() {
    String footer = htmlEscape(String(FW_VERSION) + " | " + SCHOOL_NAME);
    String html = R"rawliteral(<!DOCTYPE html><html><head><title>Admin</title><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><style>body{font-family:Arial;background:#f0f4f8;display:grid;place-items:center;min-height:100vh}.container{max-width:400px;width:90%;background:white;padding:30px;border-radius:16px}input,button{box-sizing:border-box;width:100%;padding:14px;margin-top:15px}</style></head><body><div class="container"><h2>🔐 Admin</h2><form action="/auth" method="POST"><input type="password" name="password" placeholder="Password admin" autocomplete="current-password" required><button>Login</button></form><p>)rawliteral" + footer + R"rawliteral(</p></div></body></html>)rawliteral";
    server.send(200, "text/html", html);
}

void handleAuth() {
    unsigned long now = millis();
    if ((long)(loginLockUntil - now) > 0) { server.send(429, "text/plain", "Terlalu banyak percobaan. Coba lagi nanti."); return; }
    String supplied = server.arg("password");
    if (ADMIN_PASSWORD.length() > 0 && supplied == ADMIN_PASSWORD) {
        loginFailures = 0; loginLockUntil = 0;
        uint64_t token = ((uint64_t)esp_random() << 32) | esp_random();
        char tokenHex[17]; snprintf(tokenHex, sizeof(tokenHex), "%016llX", (unsigned long long)token);
        sessionToken = tokenHex; sessionCreatedAt = now;
        server.sendHeader("Set-Cookie", "session=" + sessionToken + "; Path=/; HttpOnly; SameSite=Strict; Max-Age=1800");
        server.sendHeader("Cache-Control", "no-store");
        server.sendHeader("Location", "/config"); server.send(303, "text/plain", "");
    } else {
        if (++loginFailures >= MAX_LOGIN_FAILURES) { loginFailures = 0; loginLockUntil = now + LOGIN_LOCK_MS; }
        server.send(401, "text/html", "<h3>Login gagal</h3><a href='/'>Kembali</a>");
    }
}

// ============================================================
// CONFIG PAGE
// ============================================================
void handleConfig() {
    if (!isAuth()) {
        server.sendHeader("Location", "/");
        server.send(302, "text/plain", "");
        return;
    }

    WiFi.scanDelete();
    delay(100);
    int networkCount = WiFi.scanNetworks();

    String wifiOptions;
    if (networkCount <= 0) {
        wifiOptions = "<option value=''>⚠️ Tidak ada WiFi terdeteksi</option>";
    } else {
        for (int i = 0; i < networkCount; i++) {
            String ssid = WiFi.SSID(i);
            int rssi = WiFi.RSSI(i);
            String enc = (WiFi.encryptionType(i) == WIFI_AUTH_OPEN) ? "🔓" : "🔒";
            String selected = (ssid == WIFI_SSID) ? "selected" : "";
            wifiOptions += "<option value='" + htmlEscape(ssid) + "' " + selected + ">" +
                           htmlEscape(ssid) + " (" + String(rssi) + " dBm) " + enc + "</option>";
        }
    }

    String ipStr = (WiFi.status() == WL_CONNECTED) ? WiFi.localIP().toString() : "❌ Tidak terhubung";
    String rssiStr = (WiFi.status() == WL_CONNECTED) ? String(WiFi.RSSI()) + " dBm" : "-";
    String macStr = WiFi.macAddress();
    unsigned long uptime = millis() / 1000UL;
    String uptimeStr = String(uptime / 3600) + "h " + String((uptime % 3600) / 60) + "m";
    String statusWiFi = (WiFi.status() == WL_CONNECTED) ? "🟢 Terhubung" : "🔴 Terputus";

    // Telegram status hybrid
    String tgStatus, tgDetail;
    if (!TELEGRAM_ENABLED) {
        tgStatus = "🔴 Nonaktif (toggle OFF)";
        tgDetail = "Notifikasi tidak dikirim";
    } else if (TELEGRAM_TOKEN.length() == 0 || TELEGRAM_CHATIDS.length() == 0) {
        tgStatus = "🟡 Belum dikonfigurasi";
        tgDetail = "Isi token & chat ID di bawah";
    } else {
        int chatCount = countChatIds(TELEGRAM_CHATIDS);
        if (lastTgAttempt == 0) {
            tgStatus = "🟢 Siap (" + String(chatCount) + " chat)";
            tgDetail = "Klik Test Telegram untuk verifikasi";
        } else if (lastTgStatus == TG_OK) {
            unsigned long ago = (millis() - lastTgSuccess) / 1000UL;
            tgStatus = "🟢 OK (" + String(chatCount) + " chat)";
            tgDetail = "Sukses " + formatDuration(ago) + " lalu";
            if (tgFailCount > 0) {
                tgDetail += " · " + String(tgSuccessCount) + "✓ " + String(tgFailCount) + "✗";
            }
        } else {
            unsigned long ago = (millis() - lastTgAttempt) / 1000UL;
            tgStatus = "🔴 " + String(tgStatusName(lastTgStatus));
            tgDetail = lastTgErrorDetail;
            if (tgDetail.length() == 0) tgDetail = "Error tidak diketahui";
            tgDetail += " · " + formatDuration(ago) + " lalu";
        }
    }

    String footer = String(FW_VERSION) + " &copy; " + String(FW_COPYRIGHT);

    String html = R"rawliteral(
<!DOCTYPE html><html><head><title>Config</title><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<style>
*{box-sizing:border-box;}body{font-family:'Segoe UI',Arial;background:#f0f4f8;display:flex;justify-content:center;padding:20px;margin:0;}
.container{max-width:560px;width:100%;background:white;padding:30px;border-radius:16px;box-shadow:0 8px 24px rgba(0,0,0,.12);}
h2{color:#1a3c5e;text-align:center;margin-bottom:20px;}label{font-weight:600;display:block;margin-top:12px;font-size:14px;color:#333;}
input,select{width:100%;padding:10px;margin-top:4px;border:1px solid #ccc;border-radius:8px;font-size:14px;background:white;}
button{width:100%;padding:14px;margin-top:20px;background:#28a745;color:white;border:none;border-radius:8px;font-size:16px;font-weight:bold;cursor:pointer;}
.btn-danger{background:#dc3545;margin-top:10px;}.btn-refresh{background:#17a2b8;margin-top:10px;font-size:14px;padding:10px;}
.status{background:#e9f7fe;padding:15px;border-radius:8px;font-size:14px;border-left:4px solid #007bff;margin-bottom:20px;}
.status strong{display:block;margin-bottom:8px;color:#1a3c5e;font-size:15px;}.status-row{display:flex;justify-content:space-between;padding:4px 0;border-bottom:1px solid #d4e8f5;}
.status-row:last-child{border-bottom:none;}.status-label{color:#666;font-weight:600;}.status-value{color:#1a3c5e;font-family:monospace;font-weight:bold;}
hr{border:none;border-top:1px solid #eee;margin:20px 0;}.info{background:#fff3cd;padding:10px;border-radius:6px;font-size:12px;margin-top:10px;border-left:3px solid #ffc107;}
</style></head><body><div class="container">
<h2>⚙️ Gateway Config</h2><div class="status"><strong>📊 Status Device</strong>
<div class="status-row"><span class="status-label">🏫 Sekolah</span><span class="status-value">)rawliteral" + htmlEscape(SCHOOL_NAME) + R"rawliteral(</span></div>
<div class="status-row"><span class="status-label">🌐 IP Address</span><span class="status-value">)rawliteral" + ipStr + R"rawliteral(</span></div>
<div class="status-row"><span class="status-label">📡 WiFi</span><span class="status-value">)rawliteral" + htmlEscape(statusWiFi) + R"rawliteral(</span></div>
<div class="status-row"><span class="status-label">📶 SSID</span><span class="status-value">)rawliteral" + htmlEscape(WIFI_SSID.length() ? WIFI_SSID : "-") + R"rawliteral(</span></div>
<div class="status-row"><span class="status-label">📊 Signal</span><span class="status-value">)rawliteral" + rssiStr + R"rawliteral(</span></div>
<div class="status-row"><span class="status-label">🔗 MAC</span><span class="status-value">)rawliteral" + macStr + R"rawliteral(</span></div>
<div class="status-row"><span class="status-label">📟 Device ID</span><span class="status-value">)rawliteral" + htmlEscape(DEVICE_ID.length() ? DEVICE_ID : "-") + R"rawliteral(</span></div>
<div class="status-row"><span class="status-label">📦 Queue</span><span class="status-value">)rawliteral" + String(queueCount) + R"rawliteral( item</span></div>
<div class="status-row"><span class="status-label">⏱️ Uptime</span><span class="status-value">)rawliteral" + uptimeStr + R"rawliteral(</span></div>
<div class="status-row" style="flex-direction:column;align-items:flex-start;gap:2px;">
<div style="display:flex;justify-content:space-between;width:100%;">
<span class="status-label">📨 Telegram</span>
<span class="status-value">)rawliteral" + tgStatus + R"rawliteral(</span>
</div>
<div style="font-size:11px;color:#666;margin-top:2px;line-height:1.4;">)rawliteral" + htmlEscape(tgDetail) + R"rawliteral(</div>
</div>
</div>
<form action="/save" method="POST">
<label>🏫 Nama Sekolah</label><input type="text" name="school_name" value=")rawliteral" + htmlEscape(SCHOOL_NAME) + R"rawliteral(" placeholder="Contoh: SD PA VAN DER STEUR" required>
<label>📶 WiFi SSID</label><select name="ssid_dropdown" id="ssid_dropdown"><option value="">-- Pilih dari hasil scan --</option>)rawliteral" + wifiOptions + R"rawliteral(</select>
<input type="text" name="wifi_ssid" placeholder="Atau ketik SSID manual" value=")rawliteral" + htmlEscape(WIFI_SSID) + R"rawliteral(" required>
<label>🔑 WiFi Password</label><input type="password" name="wifi_pass" value=")rawliteral" + WIFI_PASS + R"rawliteral(">
<hr><label>🌐 API URL</label><input type="text" name="api_url" value=")rawliteral" + htmlEscape(API_URL) + R"rawliteral(" required>
<label>📟 Device ID</label><input type="text" name="device_id" value=")rawliteral" + htmlEscape(DEVICE_ID) + R"rawliteral(" required>
<label>🔐 Secret Code</label><input type="text" name="secret_code" value=")rawliteral" + htmlEscape(SECRET_CODE) + R"rawliteral(" required>
<hr><h3 style="color:#1a3c5e;font-size:15px;margin-top:20px;">📨 Notifikasi Telegram</h3>
<label>⏱️ Interval Heartbeat (Menit)</label>
<input type="number" name="hb_interval" value=")rawliteral" + String(HEARTBEAT_INTERVAL / 60000UL) + R"rawliteral(" min="1" max="1440" required>
<div class="info">💡 Seberapa sering bot kirim pesan "HEARTBEAT" ke Telegram. Default 30 menit.</div>
<label style="display:flex;align-items:center;gap:10px;cursor:pointer;margin-top:8px;">
<input type="checkbox" name="telegram_enabled" value="1" )rawliteral" + (TELEGRAM_ENABLED ? "checked" : "") + R"rawliteral( style="width:auto;margin:0;transform:scale(1.3);">
<span>Aktifkan notifikasi Telegram (boot, heartbeat, WiFi lost/restored)</span></label>
<label>🤖 Bot Token</label><input type="password" name="telegram_token" value=")rawliteral" + htmlEscape(TELEGRAM_TOKEN) + R"rawliteral(" placeholder="Bot token" autocomplete="off">
<div class="info">💡 Kosongkan jika tidak ingin menggunakan Telegram.</div>
<label>💬 Chat IDs (pisahkan dengan koma)</label><input type="text" name="telegram_chatids" value=")rawliteral" + htmlEscape(TELEGRAM_CHATIDS) + R"rawliteral(" placeholder="Contoh: CHAT_ID_1,CHAT_ID_2">
<div class="info">💡 Boleh satu, banyak, atau kosong. Satu bot per sekolah.</div>
<hr><h3 style="color:#1a3c5e;font-size:15px;margin-top:20px;">🔐 Keamanan (kosongkan jika tidak diubah)</h3>
<label>🔑 Password Admin Baru (min 6 karakter)</label><input type="password" name="admin_password" placeholder="Password admin baru (min. 6 karakter)" minlength="6">
<label>🔑 Konfirmasi Password Admin</label><input type="password" name="admin_password_confirm" placeholder="Ulangi password admin">
<div class="info">📡 Password hotspot setup ditentukan secara lokal melalui secrets.h. Hubungkan HP ke WiFi <strong>ESP32-Setup</strong>, lalu buka <strong>http://192.168.4.1</strong>.</div>
<button type="submit">💾 Simpan & Restart</button></form>
<button onclick="location.reload()" class="btn-refresh">🔄 Refresh Scan WiFi</button>
<button onclick="testHardware()" style="background:#ffc107;color:black;">🔊 Test LED & Buzzer</button>
<button id="btnTestTg" onclick="testTelegram(this)" style="background:#0088cc;color:white;">📨 Test Telegram</button>
<button onclick="location.href='/events'" style="background:#6c757d;">📋 Critical Event Log</button>
<button onclick="location.href='/queue'" style="background:#b02a37;">🧹 Kelola / Lepaskan Antrean</button>
<button onclick="location.href='/ota'" style="background:#fd7e14;">⬆️ Update Firmware (OTA)</button>
<button onclick="if(confirm('Reset semua config?')){fetch('/reset',{method:'POST'}).then(()=>location.href='/')}" class="btn-danger">🗑️ Reset Config</button>
<div class="info">💡 <strong>Tips:</strong> Jika SSID tidak muncul, refresh scan atau ketik manual.</div>
<p style="text-align:center;color:#aaa;font-size:11px;margin-top:20px;line-height:1.6;">)rawliteral" + footer + R"rawliteral(</p>
</div><script>
function testHardware(){fetch('/test-feedback',{method:'POST'}).then(r=>{if(!r.ok)alert('Test gagal: '+r.status)}).catch(e=>alert('Gagal test: '+e));}

function testTelegram(btn){
    if(!confirm('Kirim test message ke SEMUA chat ID?\n\nProses 3-15 detik.')) return;
    const label = btn.textContent;
    btn.disabled = true;
    btn.textContent = 'Mengirim...';

    const token = document.getElementsByName('telegram_token')[0].value;
    const chatids = document.getElementsByName('telegram_chatids')[0].value;

    fetch('/test-telegram', { 
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body: `telegram_token=${encodeURIComponent(token)}&telegram_chatids=${encodeURIComponent(chatids)}`
    })
    .then(r => r.json())
    .then(d => {
        btn.disabled = false;
        btn.textContent = label;
        if(!d.ok){ alert('Gagal: ' + (d.error || 'Test Telegram error')); return; }
        
        let txt = 'HASIL TEST TELEGRAM\n\nBerhasil: ' + d.sent + '\nGagal: ' + d.failed + '\n\n';
        (d.results || []).forEach(r => {
            if(r.ok) txt += '[OK] ' + r.chat + ' - terkirim\n';
            else txt += '[FAIL] ' + r.chat + '\nStatus: ' + (r.status || 'error') + '\nDetail: ' + (r.detail || '-') + '\n';
        });
        alert(txt);
    })
    .catch(e => {
        btn.disabled = false;
        btn.textContent = label;
        alert('Error: ' + e);
    });
}

document.getElementById('ssid_dropdown').addEventListener('change',function(){if(this.value)document.getElementsByName('wifi_ssid')[0].value=this.value;});
</script></body></html>)rawliteral";

    server.send(200, "text/html", html);
}

// ============================================================
// SAVE CONFIG (Dengan NVS Super Pendek)
// ============================================================
void handleSave() {
    if (!isAuth()) {
        server.send(401, "text/plain", "Unauthorized");
        return;
    }

    String ssid = server.arg("wifi_ssid");
    if (ssid.length() > 32) { server.send(400, "text/plain", "SSID terlalu panjang"); return; }
    String candidateApi = server.arg("api_url");
    if (!validHttpsUrl(candidateApi)) { server.send(400, "text/plain", "API URL wajib HTTPS dan format valid"); return; }
    if (server.arg("device_id").length() > 64 || server.arg("secret_code").length() > 256 || server.arg("school_name").length() > 80) { server.send(400, "text/plain", "Input konfigurasi melebihi batas"); return; }
    if (ssid.length() == 0) ssid = server.arg("ssid_dropdown");

    String newAdminPass = server.arg("admin_password");
    String confirmAdminPass = server.arg("admin_password_confirm");

    if (newAdminPass.length() > 0) {
        if (newAdminPass.length() < 6) {
            server.send(400, "text/html", "<h3>Password admin minimal 6 karakter</h3><a href='/config'>Kembali</a>");
            return;
        }
        if (newAdminPass != confirmAdminPass) {
            server.send(400, "text/html", "<h3>Konfirmasi password admin tidak cocok</h3><a href='/config'>Kembali</a>");
            return;
        }
    }

    // Password AP setup bersifat hardcoded agar teknisi dapat memasang banyak unit
    // menggunakan HP tanpa perlu membaca password acak dari Serial Monitor.

    bool tgEnabled = server.hasArg("telegram_enabled");
    // Ambil nilai interval heartbeat dari form
    int hbMins = server.arg("hb_interval").toInt();
    if (hbMins < 1) hbMins = 30;
    if (hbMins > 1440) hbMins = 1440;
    HEARTBEAT_INTERVAL = (unsigned long)hbMins * 60000UL; // Update variabel langsung
    saveConfig(
        ssid,
        server.arg("wifi_pass"),
        server.arg("api_url"),
        server.arg("device_id"),
        server.arg("secret_code"),
        server.arg("telegram_token"),
        server.arg("telegram_chatids"),
        server.arg("school_name"),
        newAdminPass,
        tgEnabled,
        hbMins
    );

    logCriticalEvent("RESTART_REQUESTED", "reason=config_saved");
    server.send(200, "text/html", "<h3>Tersimpan! Restart...</h3><script>setTimeout(()=>location.href='/',2000)</script>");
    delay(1000);
    WiFi.disconnect(true);
    delay(500);
    ESP.restart();
}

void handleReset() {
    if (!isAuth()) { server.send(401, "text/plain", "Unauthorized"); return; }
    if (queueCount > 0) { server.send(409, "text/plain", "Reset ditolak: masih ada absensi dalam antrean"); return; }
    sessionToken = "";
    preferences.begin("myapp", false);
    preferences.clear();
    preferences.end();
    if (queueStorageReady) LittleFS.remove(QUEUE_FILE);
    logCriticalEvent("RESTART_REQUESTED", "reason=config_reset");
    server.send(200, "text/plain", "Reset OK");
    delay(1000);
    ESP.restart();
}

// ============================================================
// HARDWARE TEST
// ============================================================
void handleTestFeedback() {
    if (!isAuth()) {
        server.send(401, "text/plain", "Unauthorized");
        return;
    }
    server.send(200, "text/plain", "Testing...");
    Serial.println("[TEST] Memulai test hardware...");

    buzzerContext = "ADMIN_TEST";
    digitalWrite(LED_PIN, LED_TAP_ON);
    soundTapSuccess();
    digitalWrite(LED_PIN, LED_TAP_OFF);
    delay(300);
    ledFailed();
    soundTapFailed();
    buzzerContext = "SYSTEM";
    Serial.println("[TEST] Selesai.");
}

// ============================================================
// TELEGRAM TEST (Bisa baca dari form tanpa simpan)
// ============================================================
void handleTestTelegram() {
    if (!isAuth()) {
        server.send(401, "application/json", "{\"ok\":false,\"error\":\"Unauthorized\"}");
        return;
    }
    if (WiFi.status() != WL_CONNECTED) {
        server.send(200, "application/json", "{\"ok\":false,\"error\":\"WiFi belum terhubung\"}");
        return;
    }

    String testToken = server.hasArg("telegram_token") ? server.arg("telegram_token") : TELEGRAM_TOKEN;
    String testChatIds = server.hasArg("telegram_chatids") ? server.arg("telegram_chatids") : TELEGRAM_CHATIDS;

    if (testToken.length() == 0) {
        server.send(200, "application/json", "{\"ok\":false,\"error\":\"Bot Token kosong\"}");
        return;
    }
    if (testChatIds.length() == 0) {
        server.send(200, "application/json", "{\"ok\":false,\"error\":\"Chat IDs kosong\"}");
        return;
    }
    if (!ensureTimeSynced()) {
        server.send(200, "application/json", "{\"ok\":false,\"error\":\"NTP belum sinkron — tunggu 10s\"}");
        return;
    }

    String oldToken = TELEGRAM_TOKEN;
    String oldChats = TELEGRAM_CHATIDS;

    TELEGRAM_TOKEN = testToken;
    TELEGRAM_CHATIDS = testChatIds;

    String msg = "🧪 <b>TEST NOTIFIKASI</b>\n\n🏫 Sekolah: <b>" + SCHOOL_NAME + "</b>\n⏰ " + getTimestamp();
    int okCount = 0, failCount = 0;
    String resultsJson = "[";
    bool first = true;

    int start = 0;
    while (start < (int)TELEGRAM_CHATIDS.length()) {
        int comma = TELEGRAM_CHATIDS.indexOf(',', start);
        if (comma < 0) comma = TELEGRAM_CHATIDS.length();
        String chatId = TELEGRAM_CHATIDS.substring(start, comma);
        chatId.trim();
        start = comma + 1;
        if (chatId.length() == 0) continue;

        String err;
        TgStatus st = sendTelegramToChatDetailed(chatId, msg, err);

        if (!first) resultsJson += ",";
        first = false;

        if (st == TG_OK) {
            okCount++;
            resultsJson += "{\"chat\":\"" + chatId + "\",\"ok\":true}";
        } else {
            failCount++;
            String safeErr = err;
            safeErr.replace("\"", "'");
            resultsJson += "{\"chat\":\"" + chatId + "\",\"ok\":false,\"status\":\"" + String(tgStatusName(st)) + "\",\"detail\":\"" + safeErr + "\"}";
        }
        if (start < (int)TELEGRAM_CHATIDS.length()) delay(300);
    }
    resultsJson += "]";

    TELEGRAM_TOKEN = oldToken;
    TELEGRAM_CHATIDS = oldChats;

    String json = "{\"ok\":true,\"sent\":" + String(okCount) + ",\"failed\":" + String(failCount) + ",\"token_len\":" + String(testToken.length()) + ",\"results\":" + resultsJson + "}";
    server.send(200, "application/json", json);
}

// ============================================================
// PENDING ATTENDANCE CHECK
// ============================================================
bool hasPendingAttendance() {
    bool espNowPending = (espNowRxQueue != nullptr) &&
                         (uxQueueMessagesWaiting(espNowRxQueue) > 0);
    return (queueCount > 0) || espNowPending;
}

// ============================================================
// OTA PAGE
// ============================================================
void handleOTAPage() {
    if (!isAuth()) {
        server.sendHeader("Location", "/");
        server.send(302, "text/plain", "");
        return;
    }

    String html = R"rawliteral(
<!DOCTYPE html><html><head><title>OTA Update</title><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<style>*{box-sizing:border-box;}body{font-family:'Segoe UI',Arial;background:#f0f4f8;display:flex;justify-content:center;padding:20px;margin:0;}.container{max-width:480px;width:100%;background:white;padding:30px;border-radius:16px;box-shadow:0 8px 24px rgba(0,0,0,.12);}h2{color:#1a3c5e;text-align:center;}input[type=file]{width:100%;padding:10px;margin-top:10px;border:1px solid #ccc;border-radius:8px;background:white;}button{width:100%;padding:14px;margin-top:20px;background:#fd7e14;color:white;border:none;border-radius:8px;font-size:16px;font-weight:bold;cursor:pointer;}.warn{background:#fff3cd;padding:12px;border-radius:8px;font-size:13px;border-left:4px solid #ffc107;margin-bottom:20px;line-height:1.6;}</style>
</head><body><div class="container"><h2>⬆️ OTA Firmware Update</h2>
<div class="warn">⚠️ <strong>Jangan matikan perangkat</strong> selama proses upload.<br>File harus <code>.bin</code> hasil <strong>Sketch &rarr; Export Compiled Binary</strong>.<br>Setelah upload selesai, ESP32 akan <strong>restart otomatis</strong>.<br>Pastikan Queue = 0 dan jangan tap kartu selama update.</div>
<form method="POST" action="/update" enctype="multipart/form-data"><input type="file" name="firmware" accept=".bin" required><button type="submit">🚀 Upload &amp; Install</button></form>
<p style="text-align:center;margin-top:20px;"><a href="/config">&larr; Kembali ke Config</a></p>
</div></body></html>)rawliteral";

    server.send(200, "text/html", html);
}

// ============================================================
// OTA FINAL HANDLER
// ============================================================
void handleOTAUpload() {
    if (!isAuth()) {
        server.send(401, "text/plain", "Unauthorized");
        return;
    }

    if (!otaUploadFinished || otaUploadFailed || Update.hasError()) {
        String reason = otaError.length()
            ? htmlEscape(otaError)
            : "Penyebab belum teridentifikasi.";

        String html =
            "<!DOCTYPE html><html><head><meta charset='UTF-8'>"
            "<meta name='viewport' content='width=device-width,initial-scale=1'>"
            "</head><body style='font-family:Arial;padding:30px;'>"
            "<h2>OTA Gagal</h2>"
            "<p><b>Penyebab:</b></p>"
            "<p style='background:#fff3cd;padding:15px;border-radius:8px;'>"
            + reason +
            "</p><a href='/ota'>Coba Lagi</a>"
            "</body></html>";

        server.send(500, "text/html", html);
        return;
    }

    server.sendHeader("Connection", "close");
    server.send(200, "text/html",
        "<!DOCTYPE html><html><body style='font-family:Arial;padding:40px;text-align:center;'>"
        "<h2>Firmware berhasil dipasang!</h2><p>ESP32 akan restart...</p></body></html>");

    logCriticalEvent("RESTART_REQUESTED", "reason=ota_install");
    delay(1000); // Kasih waktu browser buat nampilin pesan
    WiFi.disconnect(true); // Matikan WiFi dengan bersih
    delay(500);            // Tunggu WiFi bener-bener mati
    ESP.restart();         // Restart
}

// ============================================================
// OTA CHUNK HANDLER
// ============================================================
void handleOTAUploadChunk() {
    HTTPUpload &upload = server.upload();

    if (upload.status == UPLOAD_FILE_START) {
        otaUploadStarted = false;
        otaUploadFinished = false;
        otaUploadFailed = false;
        otaError = "";

        if (!isAuth()) {
            otaUploadFailed = true;
            Serial.println("OTA ditolak: belum login");
            return;
        }

        String filename = upload.filename;
        filename.toLowerCase();

        if (!filename.endsWith(".bin")) {
            otaUploadFailed = true;
            otaError = "File firmware tidak valid. Pilih file berformat .bin.";
            logCriticalEvent("OTA_REJECTED", "reason=invalid_file_extension");
            Serial.println(otaError);
            return;
        }

        if (hasPendingAttendance()) {
            otaUploadFailed = true;
            otaError = "OTA ditolak: masih ada absensi tertunda. Kirim semua antrean ke server terlebih dahulu.";
            logCriticalEvent("OTA_REJECTED", "reason=pending_attendance");
            Serial.println(otaError);
            return;
        }

        Serial.printf("OTA mulai: %s\n", upload.filename.c_str());

        if (!Update.begin(UPDATE_SIZE_UNKNOWN, U_FLASH)) {
            otaError = "ESP32 gagal memulai penulisan firmware ke flash (Update.begin). Periksa ukuran file .bin dan pengaturan partisi OTA.";
            logCriticalEvent("OTA_FAILED", "stage=begin");
            Serial.println(otaError);
            Update.printError(Serial);
            otaUploadFailed = true;
            return;
        }
        otaUploadStarted = true;
        logCriticalEvent("OTA_STARTED", "file=" + upload.filename);
    }
    else if (upload.status == UPLOAD_FILE_WRITE) {
        if (!otaUploadStarted || otaUploadFailed) return;
        size_t written = Update.write(upload.buf, upload.currentSize);
        if (written != upload.currentSize) {
            otaError = "Gagal menulis data firmware ke flash ESP32 (Update.write). Proses upload dihentikan.";
            logCriticalEvent("OTA_FAILED", "stage=write");
            Serial.println(otaError);
            Update.printError(Serial);
            Update.end();
            otaUploadStarted = false;
            otaUploadFailed = true;
        }
    }
    else if (upload.status == UPLOAD_FILE_END) {
        if (!otaUploadStarted || otaUploadFailed) return;
        if (hasPendingAttendance()) {
            Update.end();
            otaUploadStarted = false;
            otaUploadFailed = true;
            otaError = "OTA dibatalkan karena ada absensi baru masuk saat upload. Kosongkan antrean, lalu ulangi saat tidak ada aktivitas tap kartu.";
            logCriticalEvent("OTA_ABORTED", "reason=new_attendance_arrived");
            Serial.println(otaError);
            return;
        }
        if (Update.end(true)) {
            otaUploadFinished = true;
            logCriticalEvent("OTA_SUCCESS", "bytes=" + String(upload.totalSize));
            Serial.printf("OTA selesai: %u bytes\n", upload.totalSize);
        } else {
            otaError = "ESP32 gagal menyelesaikan atau memverifikasi firmware (Update.end). File mungkin tidak lengkap atau tidak cocok dengan partisi perangkat.";
            logCriticalEvent("OTA_FAILED", "stage=end_verify");
            Serial.println(otaError);
            Update.printError(Serial);
            otaUploadFailed = true;
        }
        otaUploadStarted = false;
    }
    else if (upload.status == UPLOAD_FILE_ABORTED) {
        if (otaUploadStarted) Update.end();
        otaUploadStarted = false;
        otaUploadFinished = false;
        otaUploadFailed = true;
        otaError = "Upload firmware dibatalkan atau koneksi browser terputus sebelum selesai.";
        logCriticalEvent("OTA_ABORTED", "reason=browser_disconnect_or_cancel");
        Serial.println(otaError);
    }
}

// ============================================================
// WIFI
// ============================================================
bool connectWiFi() {
    if (WIFI_SSID.length() == 0) {
        Serial.println("SSID belum dikonfigurasi");
        logCriticalEvent("WIFI_CONFIG_MISSING", "SSID belum dikonfigurasi");
        return false;
    }

    WiFi.mode(WIFI_STA);
    WiFi.begin(WIFI_SSID.c_str(), WIFI_PASS.c_str());

    Serial.print("Connecting to ");
    Serial.print(WIFI_SSID);

    for (int retry = 0; retry < 30 && WiFi.status() != WL_CONNECTED; retry++) {
        delay(500);
        Serial.print('.');
    }

    if (WiFi.status() == WL_CONNECTED) {
        Serial.println();
        Serial.println("WiFi Connected! IP: " + WiFi.localIP().toString());
        Serial.println("RSSI: " + String(WiFi.RSSI()) + " dBm");
        return true;
    }

    Serial.println("\nWiFi gagal");
    logCriticalEvent("WIFI_CONNECT_FAILED", "SSID=" + WIFI_SSID);
    return false;
}

// ============================================================
// SEND BATCH TO API
// ============================================================
bool sendBatchToAPI() {
    if (queueCount == 0) return true;
    if (WiFi.status() != WL_CONNECTED) {
        Serial.println("API: WiFi tidak terhubung");
        logApiFailure("API_DEFERRED", "reason=wifi_disconnected");
        return false;
    }
    if (!ensureTimeSynced()) {
        logApiFailure("API_DEFERRED", "reason=clock_not_valid");
        return false;
    }
    if (DEVICE_ID.length() == 0 || SECRET_CODE.length() == 0) {
        Serial.println("API: Device ID/Secret Code kosong");
        logApiFailure("API_CONFIG_ERROR", "device_id_or_secret_empty");
        return false;
    }

    static StaticJsonDocument<8192> doc;  // Keep JSON pool off loopTask stack
    doc.clear();
    doc["device_id"] = DEVICE_ID;
    doc["secret_code"] = SECRET_CODE;
    JsonArray attendances = doc.createNestedArray("attendances");
    for (int i = 0; i < queueCount; i++) {
        JsonObject item = attendances.createNestedObject();
        item["rfid"] = queueItems[i].rfid;
        item["timestamp"] = queueItems[i].timestamp;
    }

    if (doc.overflowed()) {
        Serial.println("API: JSON overflow; queue tetap");
        logApiFailure("API_PAYLOAD_ERROR", "json_document_overflow");
        return false;
    }

    String payload;
    serializeJson(doc, payload);

    HTTPClient http;
    http.useBuiltinCACertBundle();
    http.setConnectTimeout(15000);
    http.setTimeout(20000);

    if (!http.begin(API_URL)) {
        Serial.println("API HTTP begin gagal");
        logApiFailure("API_NETWORK_ERROR", "http_begin_failed");
        return false;
    }
    http.addHeader("Content-Type", "application/json");
    http.addHeader("Accept", "application/json");

    Serial.printf("Sending %d records...\n", queueCount);
    int httpCode = http.POST(payload);

    if (httpCode < 0) {
        String errText = http.errorToString(httpCode);
        Serial.printf("API HTTP ERROR: %d | %s\n", httpCode, errText.c_str());
        logApiFailure("API_NETWORK_ERROR", "code=" + String(httpCode) + " error=" + errText);
        http.end();
        return false;
    }

    String response = http.getString();
    Serial.printf("API HTTP: %d\n", httpCode);
    Serial.println("API RESP: " + response);
    http.end();

    if (httpCode >= 200 && httpCode < 300) {
        static StaticJsonDocument<2048> ack;  // Keep ACK parser off loopTask stack
        ack.clear();
        DeserializationError ackErr = deserializeJson(ack, response);

        bool accepted = false;

        if (!ackErr) {
            bool successFlag =
                (ack["success"].is<bool>() && ack["success"].as<bool>()) ||
                (ack["ok"].is<bool>() && ack["ok"].as<bool>());

            bool emsSuccess =
                (ack["status"].is<int>() && ack["status"].as<int>() == 200) &&
                (ack["message"].is<const char*>() &&
                 String(ack["message"].as<const char*>()) == "Success Attendance");

            accepted = successFlag || emsSuccess;
        }
        if (accepted) {
            static QueueItem backup[MAX_QUEUE];  // 3.2 KB backup must not live on loopTask stack
            int previousCount = queueCount;
            memcpy(backup, queueItems, sizeof(queueItems));
            queueCount = 0;
            if (!saveQueueToFlash()) {
                queueCount = previousCount;
                memcpy(queueItems, backup, sizeof(queueItems));
                Serial.println("API menerima batch, tetapi jurnal flash gagal diperbarui; antrean dipertahankan di RAM");
                logCriticalEvent("QUEUE_STORAGE_ERROR", "API accepted batch but attendance journal update failed");
                return false;
            }
            Serial.println("Batch confirmed by API; queue cleared.");
            logApiSuccess((uint32_t)previousCount);
            lastApiFailureEvent = "";
            apiFailureSuppressed = 0;
            return true;
        }
        Serial.println("API 2xx tanpa acknowledgement yang dikenali; queue dipertahankan");
        logApiFailure("API_ACK_UNRECOGNIZED", "http=" + String(httpCode) + " response=" + response.substring(0, 90));
        return false;
    }

    Serial.println("API bukan 2xx; queue tetap");
    logApiFailure("API_HTTP_REJECTED", "http=" + String(httpCode) + " response=" + response.substring(0, 90));
    return false;
}

// ============================================================
// LED
// ============================================================
void ledTap() {
    digitalWrite(LED_BUILTIN, HIGH);
    delay(100);
    digitalWrite(LED_BUILTIN, LOW);
}

void ledSuccess() {
    digitalWrite(LED_BUILTIN, HIGH);
    delay(800);
    digitalWrite(LED_BUILTIN, LOW);
    delay(200);
}

void ledFailed() {
    for (int i = 0; i < 3; i++) {
        digitalWrite(LED_BUILTIN, HIGH);
        delay(100);
        digitalWrite(LED_BUILTIN, LOW);
        delay(100);
    }
}

void ledBlink(int times) {
    for (int i = 0; i < times; i++) {
        digitalWrite(LED_BUILTIN, HIGH);
        delay(150);
        digitalWrite(LED_BUILTIN, LOW);
        delay(150);
    }
}
// ============================================================
// FUNGSI KONVERSI UID HEX KE DESIMAL 10 DIGIT (Sesuai Server EMS)
// ============================================================
String convertRfidToDecimal(String hexUid) {
    // LOGIKA ASLI v3.7.3: ambil 8 karakter HEX paling belakang,
    // ubah ke desimal, lalu format menjadi 10 digit untuk database EMS.
    if (hexUid.length() >= 8) {
        String hexData = hexUid.substring(hexUid.length() - 8);

        // Konversi HEX ke Decimal (perilaku sama dengan firmware v3.7.3)
        unsigned long decValue = strtoul(hexData.c_str(), NULL, 16);

        // Format 10 digit dengan leading zero
        char buf[12];
        sprintf(buf, "%010lu", decValue);
        return String(buf);
    }
    return hexUid; // Fallback sama seperti firmware v3.7.3
}

// ============================================================
// PROCESS ATTENDANCE
// ============================================================
void processAttendance(const String &rawUid) {
    if (!queueStorageReady) {
        Serial.println("Queue storage tidak siap; tap ditolak");
        logCriticalEvent("QUEUE_STORAGE_ERROR", "attendance rejected; LittleFS not ready");
        return;
    }
    if (!isValidRawUid(rawUid)) {
        logInvalidUid(rawUid, "not_8_to_11_hex_chars");
        return;
    }
    // 1. Konversi UID dari Reader (Hex) ke Database (Decimal)
    String uid = convertRfidToDecimal(rawUid);

    // 2. Log untuk pengecekan di Serial Monitor
    Serial.println("UID Raw (Hex): " + rawUid);
    Serial.println("UID Kirim (Dec): " + uid);

    unsigned long nowMs = millis();
    if (uid.length() == 0 || uid.length() >= sizeof(queueItems[0].rfid)) {
        Serial.println("UID kosong/terlalu panjang; diabaikan");
        return;
    }
    if (uid == lastUID && (unsigned long)(nowMs - lastReadTime) < DEBOUNCE_DELAY) {
        Serial.println("UID duplikat dalam window debounce; diabaikan"); return;
    }
    lastUID = uid; lastReadTime = nowMs;
    if (queueCount >= MAX_QUEUE) {
        Serial.println("Queue penuh!");
        if (lastQueueFullLogMs == 0 || nowMs - lastQueueFullLogMs >= 60000UL) {
            logCriticalEvent("QUEUE_FULL", "source=" + buzzerContext + " uid=" + uid + " count=" + String(queueCount));
            lastQueueFullLogMs = nowMs;
        }
        ledFailed();
        soundQueueFull();
        return;
    }

    strlcpy(queueItems[queueCount].rfid, uid.c_str(), sizeof(queueItems[queueCount].rfid));
    if (!ensureTimeSynced()) { Serial.println("Waktu belum sinkron; absensi ditahan agar timestamp tidak salah"); return; }
    strlcpy(queueItems[queueCount].timestamp, getTimestamp().c_str(), sizeof(queueItems[queueCount].timestamp));
    queueCount++;
    if (!saveQueueToFlash()) {
        queueCount--;
        Serial.println("GAGAL menyimpan antrean ke flash; absensi tidak diterima");
        logCriticalEvent("QUEUE_STORAGE_ERROR", "save failed source=" + buzzerContext + " uid=" + uid);
        return;
    }
    Serial.printf("Queued UID: %s (total %d)\n", uid.c_str(), queueCount);

    time_t now = time(nullptr);
    struct tm timeInfo = {};
    localtime_r(&now, &timeInfo);

    digitalWrite(LED_PIN, LED_TAP_ON);

    if (timeInfo.tm_hour < 7 || (timeInfo.tm_hour == 7 && timeInfo.tm_min <= 15)) {
        Serial.println("Sound: ABSEN MASUK");
        soundTapSuccess();
    } else if (timeInfo.tm_hour < 12) {
        Serial.println("Sound: ABSEN TELAT");
        soundTapLate();
    } else {
        Serial.println("Sound: ABSEN PULANG");
        soundTapHome();
    }

    digitalWrite(LED_PIN, LED_TAP_OFF);

    if (queueCount >= 5) {
        bool ok = sendBatchToAPI();
        if (ok) {
            ledSuccess();
            Serial.println("Sound: API SUKSES");
            soundApiSuccess();
        } else {
            ledFailed();
            Serial.println("Sound: API GAGAL");
            soundApiFailed();
        }
    }
}

// ============================================================
// ESP-NOW CALLBACK
// ============================================================
void OnDataRecv(const esp_now_recv_info *info, const uint8_t *incomingData, int len) {
    if (info == nullptr || incomingData == nullptr) return;
    if (len != (int)sizeof(struct_message) || espNowRxQueue == nullptr) {
        espNowInvalidCount++;
        return;
    }

    struct_message msg = {};
    memcpy(&msg, incomingData, sizeof(msg));
    msg.uid[sizeof(msg.uid) - 1] = '\0';
    msg.device_id[sizeof(msg.device_id) - 1] = '\0';
    if (msg.uid[0] == '\0' || msg.device_id[0] == '\0') {
        espNowInvalidCount++;
        return;
    }
    // NOTE: source MAC/device_id belum dapat diautentikasi tanpa daftar peer tepercaya.
    Serial.printf("[ESP-NOW] source %02X:%02X:%02X:%02X:%02X:%02X device=%s\n", info->src_addr[0],info->src_addr[1],info->src_addr[2],info->src_addr[3],info->src_addr[4],info->src_addr[5],msg.device_id);

    if (xQueueSend(espNowRxQueue, &msg, 0) != pdTRUE) {
        espNowDroppedCount++;
    }
}

// ============================================================
// WIFI EVENT
// ============================================================
void WiFiEvent(WiFiEvent_t event) {
    switch (event) {
        case ARDUINO_EVENT_WIFI_STA_GOT_IP:
            Serial.println("WiFi connected. IP: " + WiFi.localIP().toString());
            flagWifiRestored = true;
            break;
        case ARDUINO_EVENT_WIFI_STA_DISCONNECTED:
            Serial.println("WiFi disconnected");
            flagWifiLost = true;
            break;
        case ARDUINO_EVENT_WIFI_STA_CONNECTED:
            Serial.println("WiFi STA connected; waiting IP");
            break;
        case ARDUINO_EVENT_WIFI_AP_STADISCONNECTED:
            // Callback berjalan di task WiFi; pencatatan file dilakukan di loop().
            flagApClientDisconnected = true;
            break;
        case ARDUINO_EVENT_WIFI_AP_STOP:
            flagApStopped = true;
            break;
        default:
            break;
    }
}

// ============================================================
// REGISTER ROUTES
// ============================================================
void registerWebRoutes() {
    server.on("/", HTTP_GET, handleLogin);
    server.on("/auth", HTTP_POST, handleAuth);
    server.on("/config", HTTP_GET, handleConfig);
    server.on("/save", HTTP_POST, handleSave);
    server.on("/reset", HTTP_POST, handleReset);
    server.on("/test-feedback", HTTP_POST, handleTestFeedback);
    server.on("/test-telegram", HTTP_POST, handleTestTelegram);
    server.on("/ota", HTTP_GET, handleOTAPage);
    server.on("/events", HTTP_GET, handleCriticalEventsPage);
    server.on("/queue", HTTP_GET, handleQueuePage);
    server.on("/queue/release", HTTP_POST, handleQueueRelease);
    server.on("/update", HTTP_POST, handleOTAUpload, handleOTAUploadChunk);

    const char *headerKeys[] = { "Cookie" };
    server.collectHeaders(headerKeys, 1);
}

// ============================================================
// SETUP
// ============================================================
void setup() {
    // Set local timezone before writing BOOT so early events are already WIB.
    setenv("TZ", "WIB-7", 1);
    tzset();

    Serial.begin(115200);
    delay(200);

    const bool secretsReady =
        strcmp(RFID_DEFAULT_ADMIN_PASSWORD, "CHANGE_ME_ADMIN_PASSWORD") != 0 &&
        strcmp(RFID_SETUP_AP_PASSWORD, "CHANGE_ME_SETUP_AP_PASSWORD") != 0 &&
        strlen(RFID_DEFAULT_ADMIN_PASSWORD) >= 6 &&
        strlen(RFID_SETUP_AP_PASSWORD) >= 8 &&
        strlen(RFID_SETUP_AP_PASSWORD) <= 63;
    if (!secretsReady) {
        Serial.println("[FATAL] Configure private credentials in secrets.h before running this firmware.");
        while (true) delay(1000);
    }

    RFID.begin(9600, SERIAL_8N1, RXD2, -1);

    pinMode(LED_BUILTIN, OUTPUT);
    pinMode(LED_PIN, OUTPUT);
    pinMode(BUZZER_PIN, OUTPUT);
    pinMode(LED_POWER, OUTPUT);

    digitalWrite(LED_POWER, HIGH);
    digitalWrite(LED_PIN, LED_TAP_OFF);
    digitalWrite(LED_BUILTIN, LOW);
    noTone(BUZZER_PIN);

    randomSeed((uint32_t)micros());

    Serial.println("\nESP32 Gateway " + String(FW_VERSION));
    Serial.println("========================================");

    WiFi.persistent(true);
    WiFi.setAutoReconnect(true);
    WiFi.onEvent(WiFiEvent);

    loadConfig();
    ensureProvisioningCredentials();

    // LittleFS baru diformat otomatis hanya pada inisialisasi pertamanya.
    // Jika filesystem yang sudah pernah dipakai rusak, jangan format ulang karena
    // itu bisa menghapus antrean absensi yang belum terkirim.
    preferences.begin("myapp", true);
    bool queueFsInitialized = preferences.getBool("qfs_init", false);
    preferences.end();

    queueStorageReady = LittleFS.begin(false);
    if (!queueStorageReady && !queueFsInitialized) {
        Serial.println("[QUEUE] Inisialisasi LittleFS pertama: format partisi baru...");
        queueStorageReady = LittleFS.begin(true);
    }

    if (queueStorageReady) {
        preferences.begin("myapp", false);
        preferences.putBool("qfs_init", true);
        preferences.end();
        loadQueueFromFlash();
        logCriticalEvent("BOOT", "reset=" + String(resetReasonName(esp_reset_reason())) + "; fw=" + String(FW_VERSION));
    } else {
        Serial.println("[FATAL] LittleFS gagal mount; sistem masuk mode aman tanpa menerima tap baru");
    }

    bool wifiOK = connectWiFi();

    if (!wifiOK || DEVICE_ID.length() == 0 || SECRET_CODE.length() == 0) {
        Serial.println("Mode AP aktif");
        soundBootNoAP();

        WiFi.mode(WIFI_AP);
        bool apStarted = WiFi.softAP("ESP32-Setup", AP_PASSWORD);
        logCriticalEvent(apStarted ? "AP_STARTED" : "AP_START_FAILED", "SSID=ESP32-Setup");
        Serial.println("AP password: configured locally (value hidden)");
        Serial.println("AP: ESP32-Setup");
        Serial.println("http://192.168.4.1");

        registerWebRoutes();
        server.begin();

        while (true) {
            server.handleClient();
            if (flagApClientDisconnected) {
                flagApClientDisconnected = false;
                logCriticalEvent("AP_CLIENT_DISCONNECTED", "client left ESP32-Setup AP");
            }
            if (flagApStopped) {
                flagApStopped = false;
                logCriticalEvent("AP_STOPPED", "ESP32 setup access point stopped");
            }
            delay(10);
        }
    }

    Serial.println("Mode STA - semua OK");
    soundBootReady();

    registerWebRoutes();
    server.begin();
    Serial.println("Web: http://" + WiFi.localIP().toString());
    Serial.println("Firmware: " + String(FW_VERSION) + " - " + String(FW_COPYRIGHT));

    time_t bootEpoch = time(nullptr);
    esp_reset_reason_t bootReason = esp_reset_reason();
    bool clockRetained = (bootEpoch > 1700000000) &&
                         (bootReason != ESP_RST_POWERON) &&
                         (bootReason != ESP_RST_BROWNOUT);

    preferences.begin("timecfg", true);
    lastNtpSyncEpoch = preferences.getUInt("ntp_epoch", 0);
    preferences.end();

    if (clockRetained) {
        // Software/WDT restart: keep the running RTC system clock. No immediate
        // NTP request; next refresh is due six hours after the last known sync.
        ntpSynced = true;
        Serial.println("RTC clock retained: " + getTimestamp() + " (NTP skipped at restart)");
        logCriticalEvent("RTC_TIME_REUSED", getTimestamp() + "; reset=" + String(resetReasonName(bootReason)));

        if (lastNtpSyncEpoch == 0 || bootEpoch < lastNtpSyncEpoch) {
            // First boot after upgrading from firmware without a saved NTP epoch.
            lastNtpSyncEpoch = (uint32_t)bootEpoch;
            preferences.begin("timecfg", false);
            preferences.putUInt("ntp_epoch", lastNtpSyncEpoch);
            preferences.end();
        }
        if ((uint32_t)bootEpoch - lastNtpSyncEpoch >= 21600UL) {
            startNtpClient();
            logCriticalEvent("NTP_REFRESH_STARTED", "reason=last_sync_older_than_6h");
        }
    } else {
        startNtpClient();
        struct tm timeInfo = {};
        ntpSynced = getLocalTime(&timeInfo, 15000) && time(nullptr) > 1700000000;
        if (ntpSynced) {
            saveLastNtpSyncEpoch();
            flagNtpSyncCompleted = false;
            Serial.println("NTP: " + getTimestamp());
            logCriticalEvent("NTP_SYNCED", getTimestamp());
        } else {
            Serial.println("WARNING: NTP belum sinkron");
            logCriticalEvent("NTP_UNAVAILABLE", "time sync not completed at boot");
        }
    }

    espNowRxQueue = xQueueCreate(ESPNOW_RX_QUEUE_LENGTH, sizeof(struct_message));
    if (espNowRxQueue == nullptr) {
        Serial.println("ESP-NOW RX queue creation failed");
        logCriticalEvent("ESPNOW_INIT_FAILED", "reason=rx_queue_allocation");
        soundBootFailed();
        return;
    }

    notifyOnline();

    if (esp_now_init() != ESP_OK) {
        Serial.println("ESP-NOW init gagal");
        logCriticalEvent("ESPNOW_INIT_FAILED", "reason=esp_now_init_error");
        soundBootFailed();
        return;
    }
    esp_now_register_recv_cb(OnDataRecv);
    Serial.println("ESP-NOW ready");

    lastHeartbeat = millis();
    lastQueueSend = millis();

    flagWifiRestored = false;
    flagWifiLost = false;
    isBooted = true;

    Serial.println("Sistem siap!");
    Serial.println("Device: " + DEVICE_ID);
    Serial.println("IP: " + WiFi.localIP().toString());
}

// ============================================================
// LOOP
// ============================================================
void loop() {
    server.handleClient();

    // Report remaining loopTask stack headroom periodically during diagnostics.
    static unsigned long lastStackReportMs = 0;
    if (millis() - lastStackReportMs >= 30000UL) {
        lastStackReportMs = millis();
        UBaseType_t stackHighWaterRaw = uxTaskGetStackHighWaterMark(nullptr);
        Serial.printf("[STACK] loopTask high-water raw=%u\n", (unsigned)stackHighWaterRaw);
    }

    if (flagNtpSyncCompleted) {
        flagNtpSyncCompleted = false;
        if (time(nullptr) > 1700000000) {
            ntpSynced = true;
            saveLastNtpSyncEpoch();
            logCriticalEvent("NTP_RESYNCED", getTimestamp());
            Serial.println("NTP background refresh: " + getTimestamp());
        }
    }

    // If this boot reused the RTC clock without starting SNTP, start a refresh
    // only after six hours. This avoids network time requests on every soft reset.
    if (isBooted && WiFi.status() == WL_CONNECTED && !ntpClientStarted &&
        time(nullptr) > 1700000000 && lastNtpSyncEpoch > 0 &&
        (uint32_t)time(nullptr) >= lastNtpSyncEpoch &&
        ((uint32_t)time(nullptr) - lastNtpSyncEpoch) >= 21600UL) {
        startNtpClient();
        logCriticalEvent("NTP_REFRESH_STARTED", "reason=six_hour_interval");
    }

    if (flagWifiRestored) {
        flagWifiRestored = false;
        if (isBooted) {
            logCriticalEvent("WIFI_RESTORED", "IP=" + WiFi.localIP().toString());
            notifyWifiRestored();
            soundWifiRestored();
        }
    }

    if (flagWifiLost) {
        flagWifiLost = false;
        if (isBooted) {
            logCriticalEvent("WIFI_LOST", "STA disconnected");
            notifyWifiLost();
            soundWifiLost();
        }
    }

    if (flagApClientDisconnected) {
        flagApClientDisconnected = false;
        logCriticalEvent("AP_CLIENT_DISCONNECTED", "client left ESP32-Setup AP");
    }
    if (flagApStopped) {
        flagApStopped = false;
        logCriticalEvent("AP_STOPPED", "ESP32 setup access point stopped");
    }

    if (WiFi.status() == WL_CONNECTED) {
        reconnectAttempts = 0;
    } else if (millis() - lastReconnect >= 15000UL) {
        lastReconnect = millis();
        reconnectAttempts++;
        Serial.printf("WiFi reconnect #%u\n", reconnectAttempts);
        if (reconnectAttempts == 1) {
            logCriticalEvent("WIFI_RECONNECT_STARTED", "STA retry sequence started");
        }

        if (reconnectAttempts <= 10) {
            WiFi.reconnect();
        } else if (reconnectAttempts <= 20) {
            WiFi.disconnect(false, false);
            delay(100);
            WiFi.mode(WIFI_STA);
            delay(100);
            WiFi.begin(WIFI_SSID.c_str(), WIFI_PASS.c_str());
        } else {
            Serial.println("WiFi reconnect exhausted; restart");
            logCriticalEvent("WIFI_RECONNECT_EXHAUSTED", "restart after 21 reconnect checks");
            logCriticalEvent("RESTART_REQUESTED", "reason=wifi_reconnect_exhausted");
            delay(1000);
            ESP.restart();
        }
    }

    struct_message receivedMsg;
    while (espNowRxQueue != nullptr &&
           xQueueReceive(espNowRxQueue, &receivedMsg, 0) == pdTRUE) {
        String uid = String(receivedMsg.uid);
        Serial.println("[ESP-NOW] UID: " + uid);
        buzzerContext = "ESPNOW_RX";
        processAttendance(uid);
        buzzerContext = "SYSTEM";
    }

    if (espNowDroppedCount > 0) {
        uint32_t dropped = espNowDroppedCount;
        espNowDroppedCount = 0;
        Serial.printf("WARNING: %lu ESP-NOW dropped\n", (unsigned long)dropped);
        logCriticalEvent("ESPNOW_QUEUE_DROPPED", "count=" + String(dropped));
    }
    if (espNowInvalidCount > 0) {
        uint32_t invalid = espNowInvalidCount;
        espNowInvalidCount = 0;
        logCriticalEvent("ESPNOW_INVALID_FRAME", "count=" + String(invalid));
    }

    if (WiFi.status() == WL_CONNECTED && millis() - lastHeartbeat >= HEARTBEAT_INTERVAL) {
        lastHeartbeat = millis();
        notifyHeartbeat();
    }

    checkRfidUartFrameTimeout();
    while (RFID.available()) {
        handleRfidUartByte((uint8_t)RFID.read());
    }
    checkRfidUartFrameTimeout();
    checkRfidCandidateTimeout();

    if (queueCount > 0 && WiFi.status() == WL_CONNECTED &&
        millis() - lastQueueSend >= QUEUE_INTERVAL) {
        lastQueueSend = millis();
        sendBatchToAPI();
    }

    delay(10);
}