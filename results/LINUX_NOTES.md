# ЛР7 — нотатки запуску на Linux (2026-12-11)

## Середовище

- Дистрибутив: Fedora Linux 44 (KDE Plasma Desktop Edition)
- Ядро: Linux 6.19.10-300.fc44.x86_64 (x86_64, PREEMPT_DYNAMIC)
- Компілятор: g++ (GCC) 16.2.1 20261029 (Red Hat 16.2.1-3)
- CPU: 11th Gen Intel(R) Core(TM) i5-11320H @ 3.20GHz
- RAM: 7,5 GiB
- Запуск: нативно, без VM (`systemd-detect-virt` → `none`)
- Користувач: звичайний (uid=1000), без sudo; сервер слухає лише 127.0.0.1:50707

## Збирання

`make` з `-std=c++17 -O2 -Wall -Wextra -pthread` — без помилок і без попереджень.
Код broker/archive/client/common **не змінювався**.

## Тести

`bash linux_project/run_tests_linux.sh` → **PASS=52 FAIL=0** (`results/linux_console.txt`).
T7: `results/linux_t7.csv`, 3 повтори для N = 1, 5, 10; помилок (E) немає.

## Правки

1. `linux_project/run_tests_linux.sh`, функція `start_client`: перший прогін зависав на `close_client A`
   після T5. Причина: shell відкриває кінець запису FIFO кожного клієнта (`exec {fd}>...`), а клієнти, запущені
   пізніше (B, C), успадковували ці дескриптори. Тому після закриття дескриптора в shell FIFO клієнта A
   залишався відкритим на запис у процесі C, і A не отримував EOF на stdin (не надсилав QUIT).
   Виправлення: клієнт запускається в підоболонці, яка спершу закриває дескриптори FIFO інших клієнтів,
   а потім робить `exec` у `bin/client` (PID той самий). Перевірки в скрипті не змінювалися.

## Знімки екрана (`report/img/linux_*.png`)

Знято Spectacle (KDE) з вікна Konsole; tmux з 4 панелями (broker, A, B, C), команди введено в панелі клієнтів
(`tmux send-keys`), окремий сеанс брокера з каталогом `run_demo/`. Знімки 2 і 3 обрізано до області з текстом.

1. `linux_1_scenario.png` — контрольний сценарій варіанта 1 (SUB, PUB E1–E4, UNSUB, повтор E2 → DUPLICATE, STATS).
2. `linux_2_processes.png` — `ps` (archive PPID = broker), `/proc/<archive>/fd/0,1` → pipe, `ss` (127.0.0.1:50707), `events.csv`.
3. `linux_3_t7.png` — навантаження N = 1, 5, 10 по 50 PROBE і DIAG брокера (окремий прогін, не з `linux_t7.csv`).
4. `linux_4_faults.png` — `!drop` клієнта B (EOF, підписку звільнено), `kill -TERM` Archive → `HELPER_ERROR`, STATS працює, DIAG `archive=dead`.
   У рядках введення видно `^L` — це випадковий Ctrl+L, надісланий у stdin клієнтів; на роботу не вплинув.
