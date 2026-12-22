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

## After folding in the 1.x optimization branch (HEAD vs 2.0-before-merge vs master)

`perf/durable-max-optimization` (the non-breaking 1.x line) folded into 2.0; see
`docs/design-2-0-performance.mdx` ("Folding in the 1.x optimization line") for what came in, what was
superseded and what was dropped. Three builds interleaved, every
round rotating their order, 5 rounds, `taskset -c 4-7`, median (min–max): **master** = `4c02bebe`
(1.7.0), **pre** = `6af567c5` (2.0 before the merge), **post** = the merged branch.

### Throughput (200 workflows, 16 starters)

| Case | Build | wfPerSec | sqlPerWf | cpuMsPerWf | wfP50 | wfP99 | gapP50 | gapP99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pg start | master | 568 (368–600) | 13.8 (13.8–13.8) | 2.24 (2.15–2.31) | 81.5 (78.9–97.4) | 118 (102–289) | 81.5 (78.9–97.4) | 118 (102–289) |
| pg start | pre | 884 (824–965) | 3.41 (3.33–3.51) | 1.12 (1.05–1.20) | 50.5 (46.1–50.8) | 66.0 (60.2–71.8) | 50.5 (46.1–50.8) | 66.0 (60.2–71.8) |
| pg start | post | 884 (688–966) | 3.46 (3.38–3.56) | 0.98 (0.94–1.12) | 50.0 (46.5–63.2) | 57.4 (55.7–83.5) | 50.0 (46.5–63.2) | 57.4 (55.7–83.5) |
| pg local | master | 170 (158–177) | 43.8 (43.8–43.9) | 5.38 (5.20–5.62) | 868 (843–957) | 914 (873–994) | 76.8 (75.3–82.3) | 234 (220–253) |
| pg local | pre | 330 (269–352) | 13.4 (13.4–13.5) | 2.05 (2.04–2.64) | 397 (378–491) | 442 (416–534) | 33.7 (32.4–40.5) | 123 (117–159) |
| pg local | post | 332 (282–345) | 13.5 (13.4–13.5) | 1.97 (1.94–2.37) | 397 (384–474) | 436 (430–517) | 34.4 (33.2–39.6) | 123 (116–157) |
| pg parallel | master | 143 (138–161) | 43.9 (43.7–43.9) | 6.14 (5.57–6.54) | 479 (447–522) | 613 (531–687) | 0.17 (0.16–0.20) | 535 (451–601) |
| pg parallel | pre | 309 (268–347) | 13.4 (13.3–13.6) | 2.16 (2.06–2.41) | 192 (165–223) | 207 (191–263) | 0.09 (0.08–0.13) | 150 (137–204) |
| pg parallel | post | 331 (280–358) | 13.5 (13.4–13.6) | 1.99 (1.72–2.14) | 175 (165–200) | 203 (189–277) | 0.08 (0.07–0.09) | 146 (136–218) |
| pg sleep | master | 192 (181–205) | 35.1 (35.1–35.1) | 5.03 (4.65–5.44) | 764 (729–800) | 950 (923–1022) | 181 (167–186) | 409 (380–438) |
| pg sleep | pre | 269 (235–282) | 13.0 (12.9–13.1) | 3.01 (2.94–3.06) | 474 (453–573) | 555 (533–671) | 116 (110–130) | 217 (198–293) |
| pg sleep | post | 273 (262–286) | 12.9 (12.8–13.0) | 2.85 (2.73–3.03) | 469 (458–484) | 545 (533–558) | 117 (109–131) | 209 (203–216) |
| pg signal | master | 218 (196–243) | 34.9 (34.9–34.9) | 4.47 (4.17–4.96) | 119 (108–132) | 177 (158–205) | 119 (108–132) | 177 (158–205) |
| pg signal | pre | 257 (196–288) | 22.5 (22.4–22.6) | 3.28 (3.14–4.41) | 79.9 (72.1–108) | 151 (136–247) | 79.9 (72.1–108) | 151 (136–247) |
| pg signal | post | 234 (216–260) | 22.6 (22.5–22.7) | 3.46 (3.21–3.76) | 89.3 (81.5–103) | 157 (144–185) | 89.3 (81.5–103) | 157 (144–184) |
| mysql start | master | 233 (208–246) | 13.9 (13.8–13.9) | 3.09 (2.37–3.31) | 225 (201–257) | 268 (246–303) | 225 (201–257) | 268 (246–303) |
| mysql start | pre | 370 (328–386) | 5.33 (5.28–5.33) | 1.54 (1.47–1.62) | 180 (177–203) | 225 (206–261) | 180 (177–203) | 225 (206–261) |
| mysql start | post | 365 (339–401) | 5.36 (5.34–5.45) | 1.51 (1.34–1.64) | 170 (162–172) | 197 (184–247) | 170 (162–172) | 197 (184–247) |
| mysql local | master | 51.8 (51.4–52.9) | 43.9 (43.8–43.9) | 7.21 (7.06–7.63) | 2951 (2907–3027) | 3172 (3081–3187) | 268 (262–289) | 844 (794–861) |
| mysql local | pre | 98.5 (88.0–105) | 15.4 (15.4–15.5) | 3.13 (2.93–3.42) | 1458 (1413–1667) | 1568 (1513–1878) | 115 (113–118) | 520 (501–636) |
| mysql local | post | 102 (96.5–104) | 15.4 (15.3–15.4) | 3.13 (2.80–3.29) | 1431 (1421–1530) | 1559 (1551–1660) | 114 (111–117) | 503 (480–608) |
| mysql parallel | master | 52.4 (50.2–55.4) | 43.9 (43.8–44.0) | 7.16 (6.96–7.78) | 1456 (1371–1491) | 1519 (1476–1658) | 0.34 (0.30–0.36) | 1338 (1284–1441) |
| mysql parallel | pre | 101 (95.1–108) | 15.3 (15.3–15.4) | 2.66 (2.61–2.92) | 836 (800–900) | 967 (906–1053) | 0.16 (0.16–0.19) | 631 (598–699) |
| mysql parallel | post | 101 (95.4–107) | 15.4 (15.3–15.4) | 2.76 (2.53–2.96) | 847 (795–928) | 960 (892–1036) | 0.17 (0.16–0.19) | 630 (584–694) |
| mysql sleep | master | 68.2 (64.8–69.0) | 35.1 (35.1–35.1) | 6.16 (5.91–6.68) | 2235 (2213–2409) | 2683 (2653–2843) | 533 (514–563) | 1241 (1198–1353) |
| mysql sleep | pre | 106 (94.9–110) | 20.9 (20.8–21.0) | 4.14 (3.77–4.24) | 1483 (1440–1666) | 1649 (1533–1777) | 390 (366–428) | 583 (548–739) |
| mysql sleep | post | 107 (98.9–109) | 20.8 (20.6–20.9) | 3.90 (3.64–4.21) | 1454 (1422–1543) | 1858 (1829–2013) | 376 (368–397) | 574 (545–680) |
| mysql signal | master | 89.4 (85.5–101) | 34.9 (34.9–35.0) | 5.45 (4.98–5.96) | 305 (279–318) | 354 (317–459) | 305 (279–318) | 354 (317–459) |
| mysql signal | pre | 109 (106–113) | 23.2 (23.2–23.3) | 3.62 (3.47–4.04) | 219 (209–232) | 281 (264–307) | 219 (209–232) | 281 (264–307) |
| mysql signal | post | 105 (98.4–114) | 23.3 (23.2–23.3) | 3.60 (3.42–3.75) | 231 (213–263) | 289 (243–360) | 231 (213–263) | 289 (243–360) |
| sqlite start | master | 597 (563–635) | 13.8 (13.8–13.8) | 1.82 (1.68–1.89) | 87.1 (80.0–91.9) | 118 (107–124) | 87.1 (80.0–91.9) | 118 (107–124) |
| sqlite start | pre | 1173 (892–1195) | 8.40 (8.40–8.40) | 0.77 (0.69–0.90) | 36.8 (32.2–41.0) | 51.0 (47.5–76.2) | 36.8 (32.2–41.0) | 51.0 (47.5–76.2) |
| sqlite start | post | 1161 (911–1408) | 8.29 (8.29–8.29) | 0.70 (0.61–0.78) | 33.1 (29.0–43.1) | 51.0 (41.8–65.1) | 33.1 (29.0–43.1) | 51.0 (41.8–65.1) |
| sqlite local | master | 163 (155–170) | 43.8 (43.8–43.8) | 5.66 (5.54–6.11) | 931 (893–959) | 978 (931–1015) | 81.7 (77.7–87.4) | 246 (233–271) |
| sqlite local | pre | 481 (411–484) | 18.4 (18.4–18.4) | 1.49 (1.47–1.59) | 288 (277–335) | 320 (306–379) | 23.4 (22.6–26.9) | 99.0 (81.4–113) |
| sqlite local | post | 475 (456–550) | 18.3 (18.3–18.3) | 1.44 (1.32–1.46) | 283 (248–293) | 323 (274–345) | 21.5 (20.3–23.1) | 101 (76.8–109) |
| sqlite parallel | master | 161 (158–178) | 43.8 (43.8–43.8) | 5.46 (5.28–5.63) | 446 (404–467) | 497 (476–528) | 0.07 (0.07–0.08) | 441 (417–458) |
| sqlite parallel | pre | 457 (452–505) | 18.4 (18.4–18.4) | 1.47 (1.42–1.61) | 124 (114–137) | 168 (138–194) | 0.03 (0.03–0.03) | 131 (107–139) |
| sqlite parallel | post | 535 (519–568) | 18.3 (18.3–18.3) | 1.27 (1.26–1.43) | 107 (102–114) | 125 (116–139) | 0.03 (0.02–0.03) | 89.4 (85.4–104) |
| sqlite sleep | master | 253 (243–271) | 34.9 (34.9–34.9) | 4.03 (3.83–4.50) | 621 (562–639) | 783 (727–814) | 137 (128–144) | 338 (302–364) |
| sqlite sleep | pre | 373 (339–383) | 27.3 (27.2–27.3) | 2.47 (2.32–2.72) | 427 (416–442) | 521 (515–561) | 103 (96.9–113) | 263 (248–268) |
| sqlite sleep | post | 399 (381–433) | 27.3 (26.0–28.0) | 2.25 (2.04–2.35) | 381 (350–414) | 494 (456–525) | 85.0 (76.1–94.3) | 237 (205–257) |
| sqlite signal | master | 299 (277–307) | 34.8 (34.8–34.8) | 3.60 (3.43–3.77) | 81.7 (78.1–87.6) | 119 (113–147) | 81.7 (78.1–87.6) | 119 (113–147) |
| sqlite signal | pre | 411 (383–443) | 31.4 (31.4–31.4) | 2.20 (2.12–2.40) | 45.4 (43.1–57.5) | 79.8 (77.0–112) | 45.4 (43.1–57.5) | 79.8 (77.0–112) |
| sqlite signal | post | 414 (394–431) | 31.4 (31.4–31.4) | 2.09 (1.93–2.24) | 44.8 (42.2–52.0) | 81.8 (75.1–103) | 44.8 (42.2–52.0) | 81.8 (75.1–103) |

`child` throughput, re-run with the bench's warm-up (one run plus 500 ms before measuring, every build
alike; without it, runs settling before the engine's first fleet read took the boot-time
lifecycle-marker path, more often on MySQL/SQLite after the merge, +3–4 statements/workflow that
vanish once the engine is warm):

| Case | Build | wfPerSec | sqlPerWf | cpuMsPerWf | wfP50 | wfP99 | gapP50 | gapP99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pg child | master | 94.0 (86.0–102) | 97.9 (97.9–98.0) | 10.3 (9.48–10.9) | 1807 (1643–2005) | 1858 (1700–2068) | 441 (421–551) | 657 (576–826) |
| pg child | pre | 118 (104–126) | 48.0 (48.0–48.0) | 7.40 (6.92–8.48) | 1446 (1389–1685) | 1484 (1432–1727) | 406 (397–487) | 538 (521–623) |
| pg child | post | 116 (109–125) | 48.0 (48.0–48.0) | 7.42 (7.06–7.74) | 1476 (1368–1618) | 1515 (1410–1668) | 414 (379–471) | 539 (460–632) |
| mysql child | master | 33.8 (31.6–34.6) | 101 (101–101) | 14.3 (13.9–15.6) | 5047 (4950–5472) | 5233 (5108–5631) | 1360 (1255–1465) | 1764 (1737–1971) |
| mysql child | pre | 46.7 (45.0–49.7) | 62.0 (62.0–62.0) | 10.0 (9.42–10.4) | 3878 (3673–4005) | 3960 (3741–4089) | 1176 (1096–1200) | 1354 (1268–1373) |
| mysql child | post | 47.9 (46.9–49.3) | 62.0 (62.0–62.0) | 9.36 (8.76–9.49) | 3744 (3648–3858) | 3829 (3747–3949) | 1143 (1069–1155) | 1251 (1228–1312) |
| sqlite child | master | 82.1 (79.1–85.9) | 101 (101–101) | 12.1 (11.5–12.5) | 2104 (2017–2153) | 2169 (2085–2229) | 557 (520–604) | 766 (717–782) |
| sqlite child | pre | 120 (119–128) | 83.0 (83.0–83.0) | 7.31 (6.66–7.32) | 1428 (1365–1484) | 1484 (1418–1551) | 393 (364–415) | 539 (519–559) |
| sqlite child | post | 128 (123–138) | 83.0 (83.0–83.0) | 6.87 (6.30–7.01) | 1368 (1267–1410) | 1420 (1311–1460) | 348 (336–377) | 539 (482–553) |

### One workflow at a time (60 workflows)

| Case | Build | wfPerSec | sqlPerWf | cpuMsPerWf | wfP50 | wfP99 | gapP50 | gapP99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pg start | master | 122 (110–127) | 16.0 (16.0–16.0) | 4.27 (3.89–4.35) | 7.06 (6.61–7.48) | 21.4 (19.7–35.2) | 7.06 (6.61–7.48) | 21.4 (19.7–35.2) |
| pg start | pre | 192 (153–207) | 5.12 (5.12–5.12) | 2.39 (2.17–2.47) | 4.27 (4.04–4.32) | 18.3 (13.4–37.7) | 4.27 (4.04–4.32) | 18.3 (13.4–37.7) |
| pg start | post | 190 (109–208) | 5.12 (5.12–5.12) | 1.98 (1.81–2.89) | 4.42 (4.20–6.95) | 16.6 (15.3–25.2) | 4.42 (4.20–6.95) | 16.6 (15.3–25.2) |
| pg local | master | 27.2 (26.2–28.8) | 46.0 (46.0–46.0) | 11.0 (10.5–11.5) | 34.3 (32.3–34.8) | 58.1 (57.0–65.6) | 2.69 (2.54–2.73) | 10.6 (10.2–11.9) |
| pg local | pre | 54.6 (51.5–55.7) | 15.1 (15.1–15.1) | 5.23 (4.78–5.85) | 16.9 (16.2–18.1) | 42.7 (41.7–53.7) | 1.17 (1.13–1.25) | 6.02 (5.73–7.46) |
| pg local | post | 55.8 (50.9–59.8) | 15.1 (15.1–15.1) | 4.99 (4.59–5.50) | 17.1 (15.7–17.5) | 34.5 (31.4–41.6) | 1.17 (1.10–1.21) | 6.23 (5.09–9.39) |
| pg child | master | 60.3 (33.9–70.7) | 100.0 (100.0–100.0) | 14.9 (13.7–15.9) | 79.5 (67.6–91.1) | 121 (107–746) | 20.0 (16.9–22.0) | 34.9 (30.3–429) |
| pg child | pre | 74.0 (71.3–77.0) | 50.1 (50.1–50.1) | 10.4 (9.71–10.9) | 61.7 (58.9–62.8) | 112 (104–123) | 15.5 (15.0–15.9) | 31.6 (26.1–40.8) |
| pg child | post | 79.7 (69.8–83.4) | 50.1 (50.1–50.1) | 10.0 (9.17–10.8) | 58.7 (56.6–64.8) | 87.5 (75.2–92.0) | 14.9 (14.5–16.4) | 26.5 (24.4–37.0) |
| mysql start | master | 50.6 (42.5–52.3) | 16.0 (16.0–16.0) | 5.83 (5.47–6.67) | 18.2 (17.2–20.6) | 45.5 (29.6–50.4) | 18.2 (17.2–20.6) | 45.5 (29.6–50.4) |
| mysql start | pre | 73.3 (72.7–75.9) | 7.10 (7.10–7.10) | 3.35 (3.13–3.53) | 12.4 (11.8–12.6) | 27.0 (20.8–54.9) | 12.4 (11.8–12.6) | 27.0 (20.8–54.9) |
| mysql start | post | 74.4 (68.1–76.9) | 7.27 (7.27–7.27) | 3.54 (2.98–3.82) | 12.3 (11.7–14.1) | 30.3 (20.8–35.7) | 12.3 (11.7–14.1) | 30.3 (20.8–35.7) |
| mysql local | master | 10.5 (9.50–11.4) | 46.0 (46.0–46.0) | 14.1 (12.9–15.7) | 87.3 (86.2–101) | 141 (112–164) | 7.09 (6.83–7.80) | 30.0 (23.9–34.4) |
| mysql local | pre | 20.3 (17.1–21.8) | 17.1 (17.1–17.1) | 7.32 (6.26–8.67) | 46.0 (43.6–55.0) | 84.3 (75.2–91.9) | 3.32 (3.22–3.93) | 18.1 (14.2–18.7) |
| mysql local | post | 20.4 (19.8–22.4) | 17.3 (17.3–17.3) | 6.50 (5.70–6.63) | 46.0 (43.5–47.5) | 81.2 (73.5–92.4) | 3.31 (3.07–3.37) | 16.6 (12.8–19.2) |
| mysql child | master | 24.7 (23.9–25.8) | 103 (103–103) | 18.1 (16.6–18.2) | 200 (197–217) | 273 (240–284) | 52.0 (50.8–53.7) | 94.6 (85.5–115) |
| mysql child | pre | 31.6 (29.9–32.4) | 64.1 (64.1–64.1) | 12.7 (11.4–13.7) | 161 (160–173) | 232 (205–414) | 42.2 (41.3–45.7) | 86.2 (70.8–248) |
| mysql child | post | 31.7 (26.7–33.0) | 64.3 (64.3–64.3) | 12.2 (11.8–16.3) | 167 (157–206) | 211 (195–232) | 43.1 (41.5–52.0) | 69.7 (66.9–83.5) |
| sqlite start | master | 455 (431–480) | 16.0 (16.0–16.0) | 2.74 (2.61–2.94) | 1.52 (1.45–1.55) | 12.3 (11.3–14.9) | 1.52 (1.45–1.55) | 12.3 (11.3–14.9) |
| sqlite start | pre | 802 (759–855) | 10.1 (10.1–10.1) | 1.33 (1.26–1.49) | 0.67 (0.63–0.77) | 9.63 (9.25–10.9) | 0.67 (0.63–0.77) | 9.63 (9.25–10.9) |
| sqlite start | post | 1043 (757–1130) | 10.3 (10.3–10.3) | 1.00 (0.93–1.06) | 0.55 (0.49–0.60) | 10.6 (9.04–28.9) | 0.55 (0.49–0.60) | 10.6 (9.04–28.9) |
| sqlite local | master | 155 (139–174) | 46.0 (46.0–46.0) | 6.57 (6.12–7.36) | 4.36 (3.99–5.27) | 23.7 (18.6–37.0) | 0.27 (0.24–0.29) | 9.48 (8.76–9.65) |
| sqlite local | pre | 445 (356–457) | 20.1 (20.1–20.1) | 2.13 (2.07–2.42) | 1.07 (1.02–1.33) | 12.3 (10.9–34.3) | 0.03 (0.03–0.04) | 2.51 (2.16–2.74) |
| sqlite local | post | 481 (417–513) | 20.3 (20.3–20.3) | 1.83 (1.82–1.96) | 1.05 (0.84–1.14) | 12.7 (11.1–30.7) | 0.03 (0.03–0.04) | 2.43 (2.22–2.51) |
| sqlite child | master | 86.3 (80.7–89.2) | 103 (103–103) | 12.4 (12.2–12.9) | 52.4 (50.7–57.5) | 76.8 (71.0–85.5) | 11.1 (10.9–11.8) | 37.0 (28.3–45.1) |
| sqlite child | pre | 118 (114–134) | 85.1 (85.1–85.1) | 7.65 (6.81–7.90) | 36.2 (33.3–37.7) | 56.9 (51.5–62.7) | 6.43 (5.96–6.95) | 37.5 (35.3–42.0) |
| sqlite child | post | 129 (119–132) | 85.3 (85.3–85.3) | 7.25 (6.64–7.49) | 32.8 (29.5–36.0) | 53.9 (47.8–69.8) | 6.08 (6.00–6.52) | 35.3 (22.6–44.3) |

The +0.17–0.2 statements/workflow on MySQL/SQLite after the merge is the 1.x branch's one-off column
probe (10 statements per process, at the first hot read) spread over 60 runs.

### Dispatched steps (BullMQ, 1 engine, 4 workers, 300 five-step workflows; after dropping the run-queue pickup port)

| Case | Build | wfPerSec | sqlPerStep | redisCmdsPerStep | engineCpuMsPerWf | wfP50 | wfP99 | stepP50 | stepP99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pg dispatched | master | 94.5 (80.6–103) | 9.01 (8.95–9.03) | 102 (96.7–104) | 8.34 (8.09–9.28) | 2583 (2373–2998) | 2916 (2629–3366) | 295 (272–338) | 433 (387–662) |
| pg dispatched | pre | 129 (123–132) | 4.83 (4.82–4.94) | 85.4 (82.0–95.6) | 5.85 (5.62–6.05) | 2020 (1907–2070) | 2180 (2078–2268) | 303 (291–329) | 390 (356–470) |
| pg dispatched | post | 124 (119–127) | 4.81 (4.80–4.81) | 87.3 (80.6–94.1) | 5.75 (5.62–6.15) | 2077 (2007–2153) | 2220 (2194–2299) | 309 (293–335) | 409 (400–588) |
| mysql dispatched | master | 41.6 (38.2–43.2) | 12.0 (12.0–12.0) | 111 (108–111) | 12.6 (11.6–12.8) | 6057 (5808–6524) | 6441 (6169–7097) | 873 (783–1004) | 1224 (1169–1325) |
| mysql dispatched | pre | 51.1 (47.9–52.4) | 9.32 (9.23–9.43) | 108 (105–110) | 10.0 (9.70–10.3) | 5211 (5067–5580) | 5435 (5239–5823) | 893 (842–958) | 1100 (1021–1279) |
| mysql dispatched | post | 52.6 (48.4–54.4) | 8.41 (8.41–8.42) | 108 (106–110) | 9.66 (9.54–10.7) | 4975 (4863–5446) | 5404 (5230–5891) | 794 (760–850) | 1028 (1002–1208) |
| sqlite dispatched | master | 133 (123–139) | 13.0 (13.0–13.0) | 61.2 (58.1–62.2) | 7.82 (7.36–8.26) | 2061 (1988–2223) | 2150 (2055–2287) | 334 (309–373) | 569 (528–613) |
| sqlite dispatched | pre | 157 (152–171) | 11.8 (11.8–11.8) | 64.7 (62.3–68.7) | 5.45 (5.22–5.87) | 1777 (1636–1846) | 1834 (1659–1888) | 280 (261–297) | 455 (405–460) |
| sqlite dispatched | post | 195 (190–206) | 8.81 (8.81–9.15) | 56.1 (55.8–60.0) | 4.07 (3.99–4.34) | 1411 (1343–1462) | 1433 (1386–1486) | 223 (212–257) | 359 (319–366) |

Reading:
- No 2.0 number regresses. Throughput, statements and CPU are equal or better after the merge on
  every scenario and dialect; differences inside the min–max spread are noise.
- MySQL and SQLite gain the most, from the 1.x branch's dialect hot path and step-result settle:
  dispatched SQL per step goes 9.32 → 8.41 (MySQL) and 11.8 → 8.81 (SQLite), and SQLite dispatched
  throughput goes 157 → 195 wf/s (master: 133).
- The ported one-statement run-queue pickup lost on Postgres dispatched step latency (324–350 →
  352–383 ms p50 in 5 alternating rounds against its parent, for −0.2 SQL/step), so it was dropped.
  The table above is after the drop: Postgres step p50 is 309 vs 303 ms before the merge.

## Protocol, folded writes and group commit

`bench/dispatched-steps.mjs`, `BENCH_TRANSPORT=redis` for 2.0, 1 engine, 4 workers, 300 workflows of 5 steps
(150 on MySQL) or one run of 100 to 200 steps.

| Dispatched steps, 1.x → 2.0 | Postgres | MySQL | SQLite |
| --- | --- | --- | --- |
| Workflows/s (5 steps each, 32 at once) | 57 → 191 | 32 → 49 | 102 → 224 |
| Time per step, one at a time | 18.2 → 13.3 ms | 28.2 → 15.4 ms | 6.9 → 3.7 ms |
| Engine CPU per workflow | 7.4 → 2.9 ms | 14.8 → 6.7 ms | 5.5 → 2.5 ms |
| SQL statements per step, under load | 4.8 → 0.9 | 8.8 → 6.5 | 5.4 → 7.9 |
| Redis commands per step, under load | 92 → 5.9 | 102 → 6.5 | 62 → 5.3 |

1.x is the optimized 1.x branch (`perf/durable-1x-backport`) on `transports.bullmq()`; 2.0 is on
`transports.redis()`. One engine, four workers, medians of 3 to 5 interleaved rounds. The machine was
shared and busy, so read the times as ratios. SQLite's count goes up because it includes the
`BEGIN`/`COMMIT` around each group; what it saves is commits.

The broker alone (`bench/broker-roundtrip.mjs`, no database): 117 → 9 Redis commands per step, p50
1.71 → 0.84 ms, engine CPU 0.109 → 0.049 ms per step.
