# durable 2.0 bench results (branch `perf/durable-next-major` vs `master` 1.7.0)

Not a release. Both builds run the **same** bench script (`bench/primitives.mjs`, the baseline through
`BENCH_ROOT`), interleaved by `bench/compare.mjs`: for every dialect × scenario, 5 rounds of master and
5 of 2.0, alternating which goes first, each pinned with `taskset -c 4-7` (Postgres 17, MySQL 8.4 and
Redis 7 containers pinned to the same CPUs with `docker update --cpuset-cpus 4-7`; SQLite is a WAL
file in `/tmp`, `synchronous = NORMAL`, `better-sqlite3`). The box is shared (8 cores, load ~15, another
agent benching on CPUs 0–3), so every cell is **median (min–max)** of the 5 rounds. Statement counts
are deterministic (the min–max collapses); wall-clock numbers move between rounds.

Commit measured: `b0dfca5d` (beginTurn/settleTurn, lazy markers, frontier, constant SQL). The later
waiter-probe commit lowers the `start` statement counts further (see the last table).

Metrics: `wfPerSec` throughput; `sqlPerWf` statements per workflow (Knex `query` events: every
statement on every dialect, `BEGIN`/`COMMIT` included); `cpuMsPerWf` engine process CPU (user+sys) per
workflow; `wfP50`/`wfP99` start→completed latency (ms); `gapP50`/`gapP99` the gap between consecutive
progress points of a run (each local step's completion; for sleep/signal/child each suspend and the
completion), ms; `heapKbPerWf` heap growth per workflow (noisy, GC-dependent); `loopDelayP99Ms`
event-loop delay p99.

## Throughput: 200 workflows, 16 concurrent starters, one engine

Scenarios: `start` an empty workflow; `local` 10 sequential `ctx.localStep`; `parallel` 10
`ctx.localStep` under `Promise.all`; `sleep` 3 × `ctx.sleep(1ms)` (timer poll pumped every 2 ms);
`signal` 3 × `ctx.waitForSignal` answered by `engine.signal`; `child` 3 × `ctx.child` of an empty
workflow.

| Dialect | Scenario | Build | wfPerSec | sqlPerWf | cpuMsPerWf | wfP50 | wfP99 | gapP50 | gapP99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pg | start | 1.7 (master) | 338 (273–399) | 13.8 (13.8–13.8) | 3.00 (2.66–3.11) | 132 (126–164) | 208 (155–298) | 132 (126–164) | 208 (155–298) |
| pg | start | 2.0 | 579 (447–606) | 5.38 (5.32–5.42) | 1.68 (1.56–1.78) | 72.7 (68.2–85.7) | 99.1 (81.3–128) | 72.7 (68.2–85.7) | 99.1 (81.3–128) |
| pg | local | 1.7 (master) | 131 (113–139) | 43.8 (43.8–43.9) | 6.38 (6.25–6.85) | 1131 (1078–1270) | 1195 (1125–1316) | 94.7 (93.6–108) | 283 (264–401) |
| pg | local | 2.0 | 240 (219–270) | 15.4 (15.3–15.4) | 2.72 (2.44–3.03) | 528 (505–568) | 592 (556–615) | 41.9 (37.8–48.0) | 170 (159–196) |
| pg | parallel | 1.7 (master) | 136 (122–146) | 43.8 (43.8–43.8) | 6.31 (6.25–7.16) | 533 (489–610) | 624 (553–702) | 0.18 (0.18–0.25) | 533 (492–604) |
| pg | parallel | 2.0 | 260 (233–269) | 15.4 (15.4–15.5) | 2.75 (2.65–2.76) | 226 (221–249) | 260 (244–292) | 0.12 (0.11–0.13) | 196 (179–214) |
| pg | sleep | 1.7 (master) | 158 (126–177) | 35.1 (35.1–35.1) | 5.38 (5.32–6.03) | 935 (820–1168) | 1189 (1078–1375) | 205 (192–265) | 496 (437–648) |
| pg | sleep | 2.0 | 212 (143–233) | 22.1 (22.1–22.1) | 4.01 (3.66–4.46) | 727 (658–1158) | 904 (806–1351) | 176 (150–227) | 405 (356–819) |
| pg | signal | 1.7 (master) | 213 (173–230) | 34.9 (34.9–34.9) | 4.79 (4.55–5.06) | 122 (115–124) | 178 (161–369) | 122 (115–124) | 178 (161–369) |
| pg | signal | 2.0 | 221 (163–261) | 24.5 (24.2–24.8) | 3.76 (3.17–4.04) | 89.6 (81.5–104) | 179 (132–356) | 89.6 (81.5–104) | 179 (132–356) |
| pg | child | 1.7 (master) | 80.2 (73.2–87.7) | 97.8 (97.8–97.8) | 11.0 (10.4–11.7) | 2140 (1922–2334) | 2221 (1993–2390) | 553 (484–643) | 803 (729–886) |
| pg | child | 2.0 | 96.0 (72.1–105) | 54.0 (53.8–54.0) | 8.32 (7.86–9.47) | 1796 (1579–2500) | 1832 (1697–2573) | 470 (422–715) | 688 (550–1091) |
| mysql | start | 1.7 (master) | 208 (180–229) | 13.9 (13.8–13.9) | 3.03 (3.02–3.28) | 238 (231–258) | 314 (274–393) | 238 (231–258) | 314 (274–393) |
| mysql | start | 2.0 | 273 (256–355) | 7.28 (7.18–7.31) | 2.03 (1.89–2.21) | 191 (158–218) | 295 (172–326) | 191 (158–218) | 295 (172–326) |
| mysql | local | 1.7 (master) | 48.3 (39.8–52.0) | 43.9 (43.9–43.9) | 7.79 (7.40–8.19) | 3186 (2941–3987) | 3367 (3066–4181) | 293 (267–304) | 959 (854–1174) |
| mysql | local | 2.0 | 85.8 (79.3–102) | 17.4 (17.3–17.4) | 3.73 (3.45–4.03) | 1720 (1408–1840) | 1881 (1551–2087) | 121 (119–143) | 691 (499–798) |
| mysql | parallel | 1.7 (master) | 42.8 (36.3–44.9) | 43.9 (43.8–43.9) | 8.36 (7.86–9.56) | 1802 (1534–1945) | 2105 (1925–2615) | 0.45 (0.43–0.80) | 1856 (1660–2335) |
| mysql | parallel | 2.0 | 83.0 (54.0–98.2) | 17.3 (17.3–17.4) | 3.96 (3.34–4.24) | 867 (750–1424) | 1047 (828–1952) | 0.22 (0.21–0.33) | 869 (643–1502) |
| mysql | sleep | 1.7 (master) | 57.6 (47.6–63.5) | 35.1 (35.0–35.1) | 6.83 (6.80–7.80) | 2456 (2371–3097) | 3152 (2850–3778) | 587 (546–735) | 1331 (1268–1657) |
| mysql | sleep | 2.0 | 82.1 (46.8–83.6) | 27.1 (27.1–27.1) | 5.43 (5.12–6.49) | 1874 (1805–2661) | 2407 (2156–4099) | 440 (404–693) | 1059 (960–1435) |
| mysql | signal | 1.7 (master) | 76.3 (71.4–77.4) | 34.9 (34.9–35.0) | 5.70 (5.38–5.99) | 355 (328–364) | 531 (477–686) | 355 (328–364) | 531 (477–686) |
| mysql | signal | 2.0 | 101 (96.9–105) | 25.3 (25.1–25.3) | 4.10 (3.97–4.31) | 218 (216–235) | 290 (280–349) | 218 (216–235) | 290 (280–349) |
| mysql | child | 1.7 (master) | 25.7 (16.6–27.2) | 101 (101–101) | 17.4 (16.4–18.1) | 6703 (6321–10212) | 6923 (6550–11126) | 1866 (1542–2542) | 2574 (2300–4286) |
| mysql | child | 2.0 | 31.9 (28.0–41.1) | 67.3 (67.3–67.4) | 12.7 (11.3–13.3) | 5612 (4276–6451) | 5794 (4359–6718) | 1631 (1224–1707) | 1974 (1472–2499) |
| sqlite | start | 1.7 (master) | 657 (543–728) | 13.8 (13.8–13.8) | 1.95 (1.68–2.02) | 74.8 (61.6–92.2) | 102 (97.2–123) | 74.8 (61.6–92.2) | 102 (97.2–123) |
| sqlite | start | 2.0 | 1037 (903–1109) | 10.2 (10.2–10.2) | 1.11 (0.99–1.25) | 43.1 (34.2–45.2) | 62.3 (58.8–79.0) | 43.1 (34.2–45.2) | 62.3 (58.8–79.0) |
| sqlite | local | 1.7 (master) | 202 (155–243) | 43.8 (43.8–43.8) | 5.59 (5.13–6.83) | 719 (610–974) | 763 (637–1023) | 58.9 (49.3–80.7) | 181 (153–305) |
| sqlite | local | 2.0 | 635 (585–673) | 20.3 (20.3–20.3) | 1.84 (1.74–1.93) | 194 (185–214) | 202 (198–243) | 15.2 (15.0–19.8) | 53.3 (51.1–65.3) |
| sqlite | parallel | 1.7 (master) | 245 (227–259) | 43.8 (43.8–43.8) | 5.13 (4.78–5.22) | 294 (266–304) | 335 (321–394) | 0.07 (0.07–0.07) | 299 (285–352) |
| sqlite | parallel | 2.0 | 802 (754–859) | 20.3 (20.3–20.3) | 1.56 (1.51–1.62) | 70.4 (66.5–76.1) | 90.5 (85.3–101) | 0.03 (0.02–0.03) | 66.0 (63.3–76.1) |
| sqlite | sleep | 1.7 (master) | 320 (273–349) | 34.9 (34.9–34.9) | 4.11 (3.72–4.40) | 461 (416–553) | 623 (563–717) | 106 (94.9–125) | 258 (226–313) |
| sqlite | sleep | 2.0 | 541 (391–602) | 27.2 (27.2–27.2) | 2.42 (2.35–2.54) | 283 (260–404) | 367 (329–509) | 69.6 (65.1–101) | 154 (137–222) |
| sqlite | signal | 1.7 (master) | 385 (368–449) | 34.8 (34.8–34.8) | 3.30 (3.05–3.48) | 60.3 (56.3–69.8) | 89.1 (85.9–107) | 60.3 (56.3–69.8) | 89.1 (85.9–107) |
| sqlite | signal | 2.0 | 601 (492–634) | 33.3 (33.3–33.3) | 2.16 (2.10–2.32) | 30.8 (29.9–35.1) | 69.2 (60.7–77.4) | 30.8 (29.9–35.1) | 69.2 (60.7–77.4) |
| sqlite | child | 1.7 (master) | 112 (99.8–122) | 101 (101–101) | 11.2 (10.6–12.2) | 1522 (1380–1753) | 1580 (1428–1797) | 396 (349–476) | 550 (481–671) |
| sqlite | child | 2.0 | 177 (159–192) | 88.3 (88.3–88.3) | 6.78 (6.48–7.31) | 989 (906–1100) | 1014 (940–1135) | 253 (247–283) | 373 (333–439) |

## Latency: one workflow at a time (`BENCH_MODE=serial`: 60 workflows, each started after the previous completed)

| Dialect | Scenario | Build | wfPerSec | sqlPerWf | cpuMsPerWf | wfP50 | wfP99 | gapP50 | gapP99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pg | start | 1.7 (master) | 94.6 (81.1–114) | 16.0 (16.0–16.0) | 5.04 (4.60–5.69) | 8.23 (7.55–9.91) | 27.6 (22.9–38.6) | 8.23 (7.55–9.91) | 27.6 (22.9–38.6) |
| pg | start | 2.0 | 127 (103–171) | 7.12 (7.12–7.12) | 2.96 (2.46–4.12) | 5.19 (4.56–6.58) | 20.8 (15.5–33.0) | 5.19 (4.56–6.58) | 20.8 (15.5–33.0) |
| pg | local | 1.7 (master) | 21.6 (20.5–24.2) | 46.0 (46.0–46.0) | 14.0 (11.5–14.5) | 42.3 (38.7–43.8) | 91.2 (60.9–95.1) | 3.13 (2.85–3.32) | 15.8 (13.9–16.2) |
| pg | local | 2.0 | 47.8 (40.8–49.8) | 17.1 (17.1–17.1) | 6.13 (5.35–6.61) | 18.2 (17.6–21.7) | 40.8 (31.5–90.0) | 1.21 (1.18–1.41) | 8.01 (7.87–9.57) |
| pg | child | 1.7 (master) | 55.3 (44.9–60.9) | 100.0 (100.0–100.0) | 15.6 (14.8–16.6) | 86.5 (77.5–105) | 142 (126–203) | 21.7 (19.0–25.2) | 44.6 (38.2–68.0) |
| pg | child | 2.0 | 64.7 (53.2–76.0) | 55.1 (55.1–55.1) | 11.1 (10.1–11.7) | 69.5 (59.7–88.3) | 107 (98.8–179) | 17.2 (15.3–19.9) | 38.3 (28.4–73.3) |
| mysql | start | 1.7 (master) | 33.8 (26.1–46.3) | 16.0 (16.0–16.0) | 7.70 (5.96–8.13) | 24.4 (19.3–28.1) | 109 (53.8–185) | 24.4 (19.3–28.1) | 109 (53.8–185) |
| mysql | start | 2.0 | 60.3 (32.5–77.8) | 9.10 (9.10–9.10) | 4.62 (3.84–5.44) | 12.7 (11.1–19.9) | 54.7 (22.8–118) | 12.7 (11.1–19.9) | 54.7 (22.8–118) |
| mysql | local | 1.7 (master) | 8.50 (6.30–9.10) | 46.0 (46.0–46.0) | 17.6 (16.6–21.7) | 112 (95.7–151) | 293 (183–550) | 8.79 (7.62–11.7) | 51.4 (44.6–90.4) |
| mysql | local | 2.0 | 16.8 (12.5–18.4) | 19.1 (19.1–19.1) | 9.07 (8.23–10.4) | 52.1 (51.9–65.0) | 129 (84.8–300) | 3.77 (3.65–4.57) | 22.7 (17.4–38.0) |
| mysql | child | 1.7 (master) | 20.5 (13.1–21.5) | 103 (103–103) | 20.6 (20.3–23.5) | 243 (226–260) | 384 (276–945) | 61.3 (56.5–66.7) | 137 (97.0–552) |
| mysql | child | 2.0 | 25.3 (18.8–26.1) | 69.0 (69.0–69.0) | 16.1 (14.3–17.4) | 200 (195–265) | 311 (286–441) | 48.6 (48.3–60.5) | 136 (98.9–202) |
| sqlite | start | 1.7 (master) | 479 (193–547) | 16.0 (16.0–16.0) | 2.77 (2.53–3.70) | 1.41 (1.34–2.87) | 11.1 (9.29–36.9) | 1.41 (1.34–2.87) | 11.1 (9.29–36.9) |
| sqlite | start | 2.0 | 840 (596–876) | 12.1 (12.1–12.1) | 1.44 (1.37–1.68) | 0.75 (0.69–0.80) | 7.41 (7.07–9.35) | 0.75 (0.69–0.80) | 7.41 (7.07–9.35) |
| sqlite | local | 1.7 (master) | 186 (183–204) | 46.0 (46.0–46.0) | 6.80 (6.36–6.96) | 4.36 (4.24–4.58) | 18.4 (16.3–19.9) | 0.27 (0.26–0.29) | 2.61 (2.41–2.81) |
| sqlite | local | 2.0 | 620 (504–634) | 22.1 (22.1–22.1) | 2.06 (2.02–2.52) | 1.03 (1.00–1.14) | 9.33 (8.35–11.9) | 0.03 (0.03–0.04) | 1.13 (0.99–1.61) |
| sqlite | child | 1.7 (master) | 105 (102–112) | 103 (103–103) | 12.0 (11.2–12.3) | 41.2 (36.9–42.4) | 66.1 (60.0–79.0) | 10.3 (9.57–10.7) | 21.1 (19.6–27.0) |
| sqlite | child | 2.0 | 161 (158–171) | 90.1 (90.1–90.1) | 7.79 (7.17–8.04) | 26.2 (25.0–26.8) | 41.5 (38.1–46.1) | 6.37 (6.04–6.51) | 12.5 (11.8–16.2) |

(`sqlPerWf` in serial mode includes the bench's own `waitForRun` reads.)

## Memory and event loop (throughput runs)

| Dialect | Scenario | Build | heapKbPerWf | loopDelayP99Ms |
| --- | --- | --- | --- | --- |
| pg | start | 1.7 (master) | 46.0 (42.8–48.4) | 14.8 (12.0–15.0) |
| pg | start | 2.0 | 72.8 (9.83–74.4) | 14.5 (13.2–23.2) |
| pg | local | 1.7 (master) | 166 (164–172) | 12.5 (12.1–14.9) |
| pg | local | 2.0 | 98.7 (33.0–102) | 12.4 (11.8–13.7) |
| pg | parallel | 1.7 (master) | 129 (61.9–244) | 12.9 (11.9–14.5) |
| pg | parallel | 2.0 | 35.5 (28.7–41.6) | 12.3 (11.7–12.5) |
| pg | sleep | 1.7 (master) | 170 (168–174) | 12.4 (11.2–16.3) |
| pg | sleep | 2.0 | 149 (90.6–151) | 11.7 (11.3–17.8) |
| pg | signal | 1.7 (master) | 143 (143–147) | 11.7 (11.3–49.8) |
| pg | signal | 2.0 | 57.4 (39.4–64.8) | 12.8 (11.6–14.4) |
| pg | child | 1.7 (master) | 269 (259–375) | 13.5 (12.4–15.0) |
| pg | child | 2.0 | 211 (132–271) | 14.4 (14.0–20.3) |
| mysql | start | 1.7 (master) | 175 (172–180) | 12.6 (11.7–12.7) |
| mysql | start | 2.0 | 126 (120–128) | 11.8 (11.6–12.8) |
| mysql | local | 1.7 (master) | 83.4 (81.9–195) | 11.6 (11.3–12.6) |
| mysql | local | 2.0 | 147 (84.3–148) | 12.7 (11.6–16.2) |
| mysql | parallel | 1.7 (master) | 279 (278–280) | 14.3 (12.2–16.3) |
| mysql | parallel | 2.0 | 141 (135–144) | 12.3 (11.3–22.7) |
| mysql | sleep | 1.7 (master) | 178 (174–186) | 12.0 (11.2–15.8) |
| mysql | sleep | 2.0 | 88.9 (87.1–160) | 12.8 (11.9–20.8) |
| mysql | signal | 1.7 (master) | 86.4 (83.2–88.2) | 11.9 (11.5–14.6) |
| mysql | signal | 2.0 | 118 (113–122) | 11.8 (11.2–12.3) |
| mysql | child | 1.7 (master) | 400 (399–402) | 13.9 (12.9–15.4) |
| mysql | child | 2.0 | 277 (165–287) | 14.3 (11.9–16.3) |
| sqlite | start | 1.7 (master) | 30.0 (27.6–30.2) | 0.00 (0.00–0.00) |
| sqlite | start | 2.0 | 70.7 (67.5–71.1) | 0.00 (0.00–0.00) |
| sqlite | local | 1.7 (master) | 167 (43.7–189) | 0.00 (0.00–0.00) |
| sqlite | local | 2.0 | 106 (24.1–106) | 0.00 (0.00–0.00) |
| sqlite | parallel | 1.7 (master) | 170 (52.6–205) | 0.00 (0.00–0.00) |
| sqlite | parallel | 2.0 | 13.0 (12.1–13.3) | 0.00 (0.00–0.00) |
| sqlite | sleep | 1.7 (master) | 66.8 (64.8–66.9) | 125 (108–184) |
| sqlite | sleep | 2.0 | 10.6 (8.27–81.1) | 96.9 (86.6–161) |
| sqlite | signal | 1.7 (master) | 63.8 (50.3–131) | 0.00 (0.00–0.00) |
| sqlite | signal | 2.0 | 103 (63.5–104) | 0.00 (0.00–0.00) |
| sqlite | child | 1.7 (master) | 358 (357–360) | 0.00 (0.00–0.00) |
| sqlite | child | 2.0 | 347 (170–443) | 0.00 (0.00–0.00) |

Heap growth per workflow is GC-timing dependent (see the spreads); the event loop's p99 delay is
dominated by the 10 ms monitor resolution on both builds.

## Dispatched steps (BullMQ, Postgres): `bench/dispatched-steps.mjs`

300 five-step workflows, 1 engine, 4 step-worker processes, every step a dispatched `ctx.step`
(single round each, same box; SQL and Redis counts are deterministic):

| Build | SQL / step | Redis commands / step | Engine CPU / workflow | wf/s | Sticky hits |
| --- | --- | --- | --- | --- | --- |
| 1.7 (master) | 8.97 | 100.6 | 11.43 ms | 42.2 | 100% |
| 2.0 | 5.24 | 94.2 | 8.93 ms | 59.0 | 100% |

Redis commands are the server's `INFO commandstats` over the whole cluster (engines and workers),
which counts commands run inside BullMQ's Lua scripts too; the wire protocol and key layout are
unchanged in 2.0.

### More dispatched-step runs (HEAD `133d1cb1`, two interleaved rounds each)

| Scenario | Build | SQL / step | Redis cmds / step | Engine CPU / workflow | wf/s or ms / step |
| --- | --- | --- | --- | --- | --- |
| 4 engines × 4 workers, 300 five-step workflows | 1.7 (master) | 9.42, 9.36 | 104, 97 | 20.0, 18.8 ms | 65.0, 64.0 wf/s |
| 4 engines × 4 workers, 300 five-step workflows | 2.0 | 5.66, 5.33 | 104, 83 | 17.2, 14.5 ms | 59.5, 78.1 wf/s |
| one workflow, 300 sequential dispatched steps | 1.7 (master) | 7.07, 7.07 | 121, 121 | 1261, 1301 ms | 13.65, 14.36 ms/step |
| one workflow, 300 sequential dispatched steps | 2.0 | 5.04, 5.05 | 120, 121 | 1187, 1287 ms | 13.61, 14.75 ms/step |

**The dispatched path is bound by the broker, not by SQL.** 2.0 cuts its SQL by 30–40% and some
engine CPU, but a dispatched step still costs ~100–120 Redis commands (BullMQ's add, move-to-active,
completion and result jobs, counted with their Lua-internal calls). Its step-to-step latency
(~13.6 ms) did not move, and 4-engine throughput is within noise. The next lever for dispatched
steps is the broker path (fewer jobs per step, e.g. a stream consumer for results), which would
change the wire protocol. It is not part of this branch.

## After the waiter-probe commit (empty run, single round, pinned)

| Dialect | master `sqlPerWf` | `b0dfca5d` | waiter probe |
| --- | --- | --- | --- |
| pg | 13.8 | 5.38 | 3.46 |
| sqlite | 13.8* | 9.7 | 8.4 |
| mysql | 13.9 | 7.28 | 5.30 (the probe is one `SELECT` after the terminal `UPDATE`; no `RETURNING`) |

\* SQLite counts include the `BEGIN`/`COMMIT` of the one transaction per `beginTurn`.

## Where the CPU went (Postgres, `local`, 400 workflows, `--cpu-prof`, after the waiter probe)

Share of the engine process's active CPU (idle excluded). "Query building" is Knex, lodash, tarn
and `@adonisjs/lucid`; "driver" is `pg`/`pg-protocol`; "other" is Node internals (streams, timers,
microtasks, module loading).

| Build | Query building | Engine (durable) | Driver | GC | Other |
| --- | --- | --- | --- | --- | --- |
| 1.7 (master) | 26.8% | 8.1% | 16.7% | 3.7% | 44.7% |
| 2.0 | 7.8% | 20.0% | 14.9% | 6.1% | 51.2% |

In this run `sqlPerWf` went from 43.9 to 13.2. The engine's own code now makes up a larger share of a
smaller total, because the query builder all but leaves the hot path. CPU per workflow is in the
throughput table (6.4 ms → 2.7 ms).

## Push wakeups (`bench/wakeups.mjs`, HEAD `5e08cc67` + the run-queue fix)

One process, two engines on one store: a **producer** that does not run its own starts (a custom
`runDispatcher`, like a web pod) and a **worker** driven by a real `runWorkerLoop` with the embedded
worker's defaults (1 s tick, idle backoff where the engine can be woken). 2.0 wires the store's wake
bus as the provider does (Postgres only; MySQL/SQLite have none without a Redis control plane, which
is not configured here on either build). 20 runs per scenario, one at a time; `idle` runs the loop
with nothing to do for 15 s. 5 interleaved rounds per build, `taskset -c 4-7`, median (min–max):

- `sleep`: `ctx.sleep(50ms)`; latency = completion − the timer's due time.
- `pickup`: the producer starts a run, the worker must notice it; latency = start → completed.
- `signal`: the producer signals a waiting run; latency = signal → completed (already push in 1.7).

| Dialect | Scenario | Build | push | p50 ms | p99 ms | idle SQL/min | idle CPU ms/min |
| --- | --- | --- | --- | --- | --- | --- | --- |
| pg | sleep | 1.7 (master) | no | 965 (964–967) | 976 (969–1012) | — | — |
| pg | sleep | 2.0 | yes | 11.2 (10.9–16.3) | 21.5 (18.6–47.4) | — | — |
| pg | pickup | 1.7 (master) | no | 867 (866–868) | 878 (873–887) | — | — |
| pg | pickup | 2.0 | yes | 11.9 (11.4–12.4) | 33.5 (18.8–38.8) | — | — |
| pg | signal | 1.7 (master) | no | 9.0 (8.7–9.7) | 18.6 (14.7–27.7) | — | — |
| pg | signal | 2.0 | yes | 8.5 (7.3–8.6) | 14.3 (10.6–29.4) | — | — |
| pg | idle | 1.7 (master) | no | — | — | 316 (316–316) | 319 (290–398) |
| pg | idle | 2.0 | yes | — | — | 124 (124–124) | 111 (102–131) |
| mysql | sleep | 1.7 (master) | no | 974 (973–975) | 986 (982–996) | — | — |
| mysql | sleep | 2.0 | no | 23.7 (21.8–24.4) | 34.3 (31.4–66.2) | — | — |
| mysql | pickup | 1.7 (master) | no | 876 (873–878) | 884 (882–980) | — | — |
| mysql | pickup | 2.0 | no | 870 (868–871) | 880 (874–903) | — | — |
| mysql | signal | 1.7 (master) | no | 18.6 (17.1–20.9) | 23.9 (22.5–65.9) | — | — |
| mysql | signal | 2.0 | no | 15.2 (13.5–16.6) | 25.2 (16.0–38.0) | — | — |
| mysql | idle | 1.7 (master) | no | — | — | 436 (436–436) | 345 (328–354) |
| mysql | idle | 2.0 | no | — | — | 436 (436–436) | 327 (319–345) |
| sqlite | sleep | 1.7 (master) | no | 954 (953–954) | 955 (954–972) | — | — |
| sqlite | sleep | 2.0 | no | 3.3 (2.9–3.6) | 8.9 (7.1–9.5) | — | — |
| sqlite | pickup | 1.7 (master) | no | 852 (852–853) | 855 (853–861) | — | — |
| sqlite | pickup | 2.0 | no | 852 (852–852) | 854 (853–856) | — | — |
| sqlite | signal | 1.7 (master) | no | 1.4 (1.2–1.8) | 4.5 (4.1–5.5) | — | — |
| sqlite | signal | 2.0 | no | 0.7 (0.6–0.8) | 2.9 (2.4–3.8) | — | — |
| sqlite | idle | 1.7 (master) | no | — | — | 316 (316–316) | 316 (203–350) |
| sqlite | idle | 2.0 | no | — | — | 316 (316–316) | 305 (201–331) |

The 15 s `idle` window includes the backoff ramp (2, 4, 8 s… waits). Steady state, measured
separately over 2 minutes (2 rounds per build, Postgres):

| Build | push | idle SQL / min | idle CPU ms / min |
| --- | --- | --- | --- |
| 1.7 (master) | no | 316.5, 316.5 | 295, 297 |
| 2.0 | yes (LISTEN/NOTIFY) | 29.5, 29.5 | 52.5, 62.9 |

Reading:
- Timer wakes come from the writing instance's in-process wake on every dialect: a sleep resumes
  within ~3–24 ms of its due time instead of on the next 1 s tick (Postgres 965 → 11 ms,
  MySQL 974 → 24 ms, SQLite 954 → 3 ms).
- A run started by another process is picked up through the wake bus on Postgres (867 → 12 ms).
  MySQL and SQLite have no `LISTEN`: without a Redis control plane they still find it on the next
  tick (unchanged, ~850–880 ms), and their idle loop keeps its fixed 1 s tick (unchanged idle cost).
  With a control plane configured, 1.7 already nudged idle workers (`enqueued`) on every dialect; 2.0
  keeps that path.
- Signal delivery was already push in 1.7 (the signalling process resumes the run); the small gain
  is the 2.0 turn path.
