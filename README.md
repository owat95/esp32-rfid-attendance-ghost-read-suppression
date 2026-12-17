# ESP32 RFID Attendance Gateway — Ghost Read Suppression

ESP32-based RFID attendance gateway firmware for a 125 kHz RDM6300 reader. This version adds a three-frame cadence validator before a UART UID is allowed into the normal attendance pipeline.

> **Security:** this public repository intentionally does not contain deployment passwords, Wi-Fi credentials, device secrets, Telegram bot tokens, or API keys. Create a private local `secrets.h` before compiling.

## Highlights

- RDM6300 UART input on ESP32 UART2 RX, GPIO 16, 9600 baud, 8N1.
- Strict frame validation: `STX + 10 ASCII-HEX UID characters + 2 ASCII-HEX XOR checksum characters + ETX`.
- Three consecutive, identical UID frames are required before dispatch.
- Inter-frame cadence window: 25–220 ms.
- Candidate timeout and reset on malformed frames, UID changes, invalid cadence, and stray UART bytes.
- One dispatch per reader presentation; the presentation latch is released after more than 500 ms without a valid reader frame.
- RAM-only RFID and buzzer diagnostics; normal attendance taps do not add entries to the Critical Event Log.
- Existing attendance queue, EMS API integration, ESP-NOW receive path, web configuration, OTA, and critical-event logging are retained from the source firmware.

The validator suppresses inconsistent or isolated ghost frames. It does **not** eliminate electrical or electromagnetic interference at the reader, and repeated interference that produces three identical, correctly timed frames may still pass.

## Hardware

- Classic ESP32 board (source target: **ESP32 Dev Module**).
- RDM6300 125 kHz reader and compatible antenna coil.
- Reader TX connected to ESP32 GPIO 16 (UART2 RX).
- Common ground between reader and ESP32.
- RDM6300 supply and UART voltage levels must match the exact reader-board variant. Verify the TX voltage is safe for the ESP32 input; use appropriate level shifting if needed.

## Requirements

- Arduino IDE or compatible Arduino build environment.
- Arduino-ESP32 core 3.x (as indicated by the source header).
- ArduinoJson library.

The source package has been reviewed for embedded credential values, but a full compile against your exact board package and library versions has not been verified as part of this repository preparation. Compile and test on one spare ESP32 before deploying to other units.

## Private credentials — required before compiling

1. Copy `secrets.example.h` to a new file named `secrets.h` in the same folder as the `.ino` file.
2. Replace both placeholder values in `secrets.h`:
   - `RFID_DEFAULT_ADMIN_PASSWORD`: initial local web-admin password (at least 6 characters).
   - `RFID_SETUP_AP_PASSWORD`: password for the `ESP32-Setup` access point (8–63 characters).
3. Keep `secrets.h` private. The repository `.gitignore` excludes it automatically.
4. Never paste Wi-Fi passwords, device secret codes, Telegram bot tokens, chat IDs, or API keys into the public source.

The firmware intentionally stops during startup if the example placeholders are left unchanged. The AP password is not printed to Serial and is not displayed in the setup page.

Runtime configuration such as Wi-Fi SSID/password, device ID, EMS secret code, and Telegram settings is entered through the device setup page and stored in ESP32 Preferences (NVS), not committed to this repository.

## Build and first setup

1. Prepare the private `secrets.h` as described above.
2. Open `ESP32_RFID_Gateway_v3.8.13_3Frame_Cadence_Validator.ino` in Arduino IDE.
3. Select **ESP32 Dev Module** and the appropriate ESP32-Dev board port.
4. Install ArduinoJson if it is not already installed.
5. Compile and upload to one test unit.
6. When the device is in setup AP mode, connect to `ESP32-Setup` using the locally configured AP password and open `http://192.168.4.1`.
7. Enter the deployment's Wi-Fi and EMS configuration in the web interface.

Do not use **Erase All Flash Contents** when updating an existing attendance gateway unless you have separately backed up its configuration and pending attendance queue.

## RFID validation behavior

| Stage | Requirement |
|---|---|
| Frame | STX/ETX, exact 12-character payload, hexadecimal characters, valid XOR checksum |
| Candidate | Same 10-character UID on three consecutive valid frames |
| Cadence | Each matching frame must arrive 25–220 ms after the previous one |
| Reset | Malformed frame, UID change, out-of-window cadence, candidate timeout, or stray UART data |
| Presentation latch | Suppress repeat dispatch while the same presentation continues; release after more than 500 ms without a valid frame |
| Attendance dispatch | Only after the third matching frame; existing attendance debounce remains in place |

There is no UID allowlist or denylist in this validator. Any UID that passes the frame and cadence checks is forwarded to the existing attendance logic.

## Diagnostics

The dashboard's recent RFID UART history is a RAM ring buffer. It can show candidate progression and reset reasons such as `CANDIDATE_1/3`, `CANDIDATE_2/3`, `CANDIDATE_RESET`, `FRAME_CONFIRMED_DISPATCHED`, and `PRESENTATION_RELEASED`. RAM diagnostics are cleared when the ESP32 restarts.

The Critical Event Log is separate: it is capped at 4 KB, rotates on the configured 24-hour schedule when time is valid, and preserves the reserved filesystem space for the attendance queue. It may stop accepting new critical events when full until the next rotation.

## Repository hygiene

- Keep `secrets.h` out of GitHub.
- Do not commit firmware binaries, build output, local logs, device exports, or screenshots containing credentials.
- Review changes before every public commit. If a real credential was ever committed, deleting it from the latest file is not enough: rotate/revoke it and clean the repository history.

## License

No license is included yet. Add a license only after deciding what reuse and redistribution terms you want to allow.
rajacyberdotnet2026
