# EventHub — ЛР №7 «Організація взаємодії між процесами», варіант 1

Локальний брокер подій (publish/subscribe) із підтвердженим архівом.
ОС: **Windows**, мова: **C++17**, нативні API (Winsock, Win32 pipes).

## Процеси та IPC

| Процес  | Роль | Хто |
|---------|------|-----|
| `broker`  | сервер: з'єднання, підписки, розсилка, STATS | Учасник 1 |
| `client` ×3 (A, B, C) | видавці й підписувачі | Учасник 2 |
| `archive` | записує події в `events.csv`, підтверджує ACK | Учасник 3 |
| `loadtest`, логер, метрики | T7, `journal.csv`, CPU/RAM | Учасник 4 |

* **IPC №1:** TCP loopback `127.0.0.1:<port>` (клієнти ↔ broker).
* **IPC №2:** два анонімні канали (`CreatePipe`) broker ↔ archive (stdin/stdout дочірнього процесу).

Запуск: `broker --port 50707`, `client --port 50707 --id A` (B, C).

## Протокол клієнт ↔ broker (текст, UTF-8, `;` — роздільник, кінець `\n`)

```
REQ;<request_id>;<client_id>;<OP>;<arg1>;...
RES;<request_id>;OK;<data...>
RES;<request_id>;ERR;<code>
EVT;EVENT;<event_id>;<topic>;<value>
```

* Запит ≤ 512 байтів, відповідь/подія ≤ 4096 байтів (включно з LF). Поля не містять `;`, CR, LF.
* `request_id` — додатне ціле, унікальне в межах з'єднання; один незавершений REQ на з'єднання.
* `client_id`: `A`, `B`, `C` або `L1`…`L10`. Перший запит — `HELLO`.
* `EVT` можуть надійти між будь-якими `RES` — клієнт читає сокет окремим потоком.

| Операція | Запит | Успішна відповідь |
|----------|-------|-------------------|
| HELLO | `REQ;1;A;HELLO` | `RES;1;OK;<PID broker>` |
| QUIT | `REQ;n;A;QUIT` | `RES;n;OK`, потім закриття з'єднання |
| PROBE | `REQ;n;A;PROBE;<token>` | `RES;n;OK;<token>` (через Archive) |
| SUB / UNSUB | `REQ;n;A;SUB;TEMP` | `RES;n;OK;TEMP` (повторний SUB не дублює; UNSUB ідемпотентний) |
| PUB | `REQ;n;C;PUB;E1;TEMP;21` | `RES;n;OK;E1` після ACK Archive |
| STATS | `REQ;n;A;STATS` | `RES;n;OK;TEMP=3;BUILD=1;SUBS=2` |

Теми: `TEMP`, `BUILD`. `SUBS` — загальна кількість активних підписок.

### Коди помилок

`BAD_REQUEST` (некоректний формат/аргументи/чужий client_id), `UNKNOWN_OP`, `NOT_FOUND`,
`CONFLICT`, `BAD_STATE` (команда до HELLO, повторний HELLO), `DUPLICATE` (зайнятий client_id
або повторний event_id), `HELPER_ERROR` (Archive не відповів/впав), `BUSY`.

## Контракт broker ↔ Archive (погоджено, реалізує Учасник 3)

Транспорт: два анонімні канали (`CreatePipe`). Broker запускає `archive.exe` з тієї ж папки
(`CreateProcessW`, `STARTF_USESTDHANDLES`, `CREATE_NEW_PROCESS_GROUP`) до створення сокетів,
тому Archive не успадковує сокети Broker. Кінці каналів, що лишаються в Broker, неуспадковувані;
кінці дочірнього процесу Broker закриває одразу після `CreateProcessW`.

Рядки ASCII, кінець `\n`, один запит — одна відповідь, один незавершений запит одночасно.
Broker пише в stdin Archive, читає зі stdout; діагностика Archive — лише stderr.

```
broker -> archive:  PROBE;<token>                     archive -> broker:  ACK;<token>
broker -> archive:  PUB;<event_id>;<topic>;<value>    archive -> broker:  ACK;<event_id>
                                                                          ERR;DUPLICATE
                                                                          ERR;IO_ERROR
інший рядок                                           archive -> broker:  ERR;BAD_REQUEST
```

У коді Broker залежить лише від інтерфейсу `ArchiveLink` (`src/broker/archive_link.hpp`);
реалізація — `PipeArchiveLink` (`src/broker/pipe_archive_link.*`), процес — `src/archive`.

* Archive записує подію в `events.csv` (`event_id,topic,value`) і робить flush ДО відправки ACK;
  кожен `event_id` записується рівно один раз за сеанс.
* Archive завершується з кодом 0, коли stdin повертає EOF / `ERROR_BROKEN_PIPE`.
* Broker (`PipeArchiveLink`) чекає відповідь до 10 с. EOF, `ERROR_BROKEN_PIPE`, помилка `WriteFile`,
  тайм-аут або неочікувана відповідь → `HelperError` → клієнту `ERR;HELPER_ERROR`.
  Після цього всі наступні виклики Archive одразу повертають `HelperError`; автоматичного перезапуску немає.
* Завершення Broker: закрити канал команд → Archive отримує EOF і виходить → `WaitForSingleObject`
  (до 5 с) → `GetExitCodeProcess` → закрити `HANDLE`.
* Журнал Broker: `ARCHIVE_START`, `ARCHIVE_DOWN`, `ARCHIVE_TIMEOUT`, `ARCHIVE_EXIT`.

## Правила синхронізації в Broker

* Один `mutex` стану; жодного I/O і жодних викликів Archive під ним.
* На кожного клієнта: reader-потік + writer-потік + обмежена черга (20 повідомлень).
  Переповнення черги або таймаут `send` (2 с) = повільний клієнт → відключення + запис у журнал.
* `event_id` резервується до виклику Archive (`pending_`), тож два одночасні PUB з тим самим id
  не пройдуть обидва.

## Журнал

`journal.csv`: `time,pid,role,client_id,request_id_or_event,operation,result`.
Інтерфейс логера: `logger().init(path, role)`, `logger().log(client_id, ref, op, result)`.

## Збирання

Visual Studio 2022: *File → Open → Folder* на корінь репозиторію (є `CMakeLists.txt`), конфігурація Release.
Або в «Developer Command Prompt»:

```
cmake -S . -B build
cmake --build build --config Release
```

## Тести

`tools/smoke_test.ps1 -Port 50707` — швидка перевірка контрольного сценарію без готового клієнта.

## Розподіл модулів

1. **Broker** (`src/broker`) — Учасник 1.
2. **protocol + client** (`src/common/protocol.*`, `src/client`) — Учасник 2.
3. **archive + міст** (`src/archive`, `PipeArchiveLink`) — Учасник 3.
4. **logger + loadtest + метрики** (`src/common/logger.*`, `src/loadtest`, `tools`) — Учасник 4.

`src/common/protocol.hpp` і `logger.hpp` зараз — тимчасові мінімальні версії, щоб Broker збирався
вже сьогодні; власники замінюють їх своїми, зберігаючи імена функцій.
