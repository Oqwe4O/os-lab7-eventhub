# ЛР7 — EventHub (варіант 1): служба подій і підписок

Лабораторна робота №7 з курсу «Операційні системи», група ПЗ-22. Основна реалізація — **Linux**
(C++17, GCC/Clang, нативні POSIX API).

Брокер приймає TCP-з'єднання клієнтів, зберігає підписки на теми `TEMP` і `BUILD` і розсилає події
підписникам одразу після того, як допоміжний процес `archive` підтвердив їх збереження.

## Структура репозиторію

```
.
├── README.md                 опис проєкту і контракт протоколу
├── linux_project/            вихідний код (Linux)
│   ├── common.h, common.cpp  спільне: читання рядків, надсилання, журнал, час, діагностика
│   ├── broker.cpp            сервер: TCP, підписки, події, запуск і обмін з archive
│   ├── archive.cpp           помічник: пише events.csv і підтверджує збереження (ACK)
│   ├── client.cpp            клієнт A/B/C і режим навантаження --load N
│   ├── Makefile              збирання: make -> bin/broker, bin/archive, bin/client
│   ├── run_tests_linux.sh    автоматичні тести T1–T7 і замір продуктивності
│   └── lab7_linux.sln, *.vcxproj   проєкт Visual Studio (Makefile-проєкт для редагування коду)
└── results/                  результати запуску на Linux
    ├── linux_console.txt     повний вивід тестів (CHECK PASS/FAIL)
    ├── linux_t7.csv          заміри T7: 1, 5, 10 клієнтів по 50 PROBE
    ├── LINUX_NOTES.md        середовище запуску
    └── linux_run/            журнали, events.csv і вивід клієнтів для кожного тесту
```

## Гілки

| Гілка | Що в ній робиться |
|-------|-------------------|
| `main` | стабільна версія, що проходить усі тести |
| `broker` | сервер: з'єднання, підписки, PUB/STATS, синхронізація |
| `archive` | помічник archive і канали broker ↔ archive |
| `client` | клієнт, режим навантаження T7 |
| `tests` | скрипт тестів, результати, звіт |

Зміни потрапляють у `main` через pull request після того, як `bash linux_project/run_tests_linux.sh` дає `FAIL=0`.

## Процеси

| Процес | Кількість | Роль |
|--------|-----------|------|
| `broker` | 1 | сервер: TCP 127.0.0.1:50707, стан підписок і подій, потік на з'єднання |
| `archive` | 1 | помічник: запускається брокером (`fork` + `dup2` + `execv`), пише `events.csv`, підтверджує збереження |
| `client` | ≥ 3 | клієнти A, B, C (видавці/підписувачі); `--load N` — тестовий режим T7 (L1..L10) |

## Два механізми IPC

1. **TCP loopback** (`socket/bind/listen/accept4`, `connect`, `send(MSG_NOSIGNAL)`, `recv`) — клієнти ↔ broker.
2. **Два анонімні канали** `pipe2(O_CLOEXEC)`: `command` (broker → archive, stdin помічника) і `reply`
   (archive → broker, stdout помічника). stderr помічника — консоль (діагностика, не протокол).

## Протокол TCP (ASCII, поля через `;`, кінець рядка LF)

```
REQ;<request_id>;<client_id>;<OP>;<arg1>;...
RES;<request_id>;OK;<data1>;...
RES;<request_id>;ERR;<error_code>
EVT;EVENT;<event_id>;<topic>;<value>
```

* `request_id` — додатне ціле (до 9 цифр), **строго зростає** в межах з'єднання; RES повторює ID.
* Запит ≤ 512 байтів, відповідь/подія ≤ 4096 байтів (разом з LF). Задовгий кадр → `RES;0;ERR;BAD_REQUEST` і закриття.
* Один незавершений REQ на з'єднання; EVT можуть надійти між будь-якими відповідями.
* Ідентифікатори і значення: `[A-Za-z0-9_.-]`, до 32 символів (token PROBE — до 64).

| Операція | Відповідь OK | Помилки |
|----------|--------------|---------|
| `HELLO` (client_id = A, B, C, L1..L10) | `OK;WELCOME;<id>;<broker_pid>` | BAD_REQUEST, BAD_STATE (повторний HELLO), DUPLICATE (ID зайнятий) |
| `SUB <topic>` (TEMP, BUILD) | `OK;SUBSCRIBED;<topic>` або `OK;ALREADY;<topic>` | NOT_FOUND, BAD_REQUEST |
| `UNSUB <topic>` | `OK;UNSUBSCRIBED;<topic>` | BAD_STATE (не підписаний), NOT_FOUND |
| `PUB <event_id> <topic> <value>` | `OK;PUBLISHED;<id>;delivered=<n>` після ACK Archive | DUPLICATE, NOT_FOUND, BAD_REQUEST, HELPER_ERROR, BUSY |
| `STATS` | `OK;TEMP=<n>,BUILD=<n>;SUBS=<id>:<topic>,...` (`SUBS=-`, якщо порожньо) | — |
| `PROBE <token>` | `OK;PROBE;<token>` (token пройшов через Archive) | HELPER_ERROR |
| `DIAG` (дозволено без HELLO) | `OK;pid=..;archive_pid=..;archive=alive/dead;cpu_ms=..;rss_kb=..;clients=..` | — |
| `QUIT` | `OK;BYE`, потім сервер закриває з'єднання | — |
| інше | — | UNKNOWN_OP; до HELLO — BAD_STATE; чужий client_id — BAD_REQUEST |

## Протокол каналу broker ↔ archive

```
PROBE;<token>                                   -> ACK;PROBE;<token>
SAVE;<event_id>;<topic>;<value>;<publisher>     -> ACK;SAVE;<event_id>   (після fflush + fsync)
END                                             -> ACK;END, вихід з кодом 0
```
Один писач на кожен канал; запити до Archive серіалізовані mutex-ом. Тайм-аут відповіді 5 с.
EOF / EPIPE / тайм-аут / чужа відповідь → помічник вважається недоступним, залежні операції отримують `HELPER_ERROR`
(безпечні STATS, SUB, UNSUB, DIAG працюють далі). Потік-збирач `waitpid` журналює код завершення Archive.

## Правила синхронізації

* Спільний стан (`g_clients`, `g_subs`, `g_accepted`, `g_pending`, лічильники) — під одним mutex; mutex **не утримується**
  під час обміну з Archive і запису в сокети.
* PUB: перевірка унікальності + резервування ID (`g_pending`) — одна дія під mutex → два одночасні PUB з тим самим ID дають
  рівно один OK і один DUPLICATE. Після ACK Archive подія стає прийнятою, підписувачам надсилається EVT, потім — RES видавцю
  (порядок подій одного послідовного видавця зберігається).
* Кожен сокет має власний mutex запису — відповіді й події не перемішуються.
* Повільний одержувач: `SO_SNDTIMEO` = 2 с; при невдалому записі з'єднання закривається з записом у журнал
  (доставка від'єднаним клієнтам не гарантується).
* Межі: 16 з'єднань (далі `RES;0;ERR;BUSY`), 1000 подій за сеанс брокера (далі `BUSY`), 2 теми.

## Збирання і запуск (Linux)

```
cd linux_project && make
./bin/broker --port 50707 --dir ../run          # сам запускає ./bin/archive
./bin/client --port 50707 --id A                 # в окремих терміналах: A, B, C
./bin/client --port 50707 --load 10 --count 50   # T7
bash run_tests_linux.sh                          # усі тести T1–T7 -> ../results/
```
Службові команди клієнта: `!wait-event <id> [ms]`, `!sleep <ms>`, `!drop` (розрив без QUIT), `!raw <рядок>`.
Зупинка брокера: Ctrl+C або `kill -TERM <pid>` — закриває клієнтів, надсилає Archive `END`, чекає його завершення.

## Файли результатів (у `--dir`)

* `events.csv` — архів (Archive): `time,archive_pid,event_id,topic,value,publisher`;
* `journal.csv` (broker), `journal_archive.csv`, `journal_client_<id>.csv` — `time,pid,role,client_id,req_or_event,op,result`.
