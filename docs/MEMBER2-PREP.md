# Member 2 Prep — R.M.S.S. Rathnayaka (234178M)
## Multithreaded Room Management & Composition Root

Use this for viva / demo: **What → Where → Why → Theory → One-line answer**.

---

## 1. Your ownership (claim this clearly)

| File / concern | Your role |
|----------------|-----------|
| `RoomManager.java` | Concurrent room registry, command routing off I/O, create/join/leave, cleanup |
| `GameRoom.java` | Per-room lifecycle (`WAITING` → `PLAYING` → `FINISHED`/`CLOSED`), players, answers, timers |
| `Player.java` | Shared player model (id, name, score) used across client/server |
| `NioGameServerMain.java` | Composition root: wire services once, start them, JVM shutdown hook |
| Architecture | Multithreaded pools, `ConcurrentHashMap`, atomics / CAS-style safety, clean shutdown |

**Report paragraph (memorize):**
> RoomManager and GameRoom keep each room/player in concurrent structures. A room is WAITING, PLAYING, or finished/closed and is removed when empty. Lobby/room summaries feed UDP discovery. NioGameServerMain creates shared services once; its shutdown hook stops pools and closes NIO/WS/HTTP/discovery cleanly. Game/question work runs on room/dispatch workers so the selector thread is never blocked by a turn.

---

## 2. Architecture overview (draw this)

```
Clients (TCP NIO / WebSocket)
        │
        ▼
 I/O threads (selector / WS reader)  ← only accept/read/write, enqueue work
        │  RoomManager.dispatch(...)
        ▼
 SessionDispatcher pool ("session-dispatch")
        │  handle CREATE/JOIN/ANSWER/...
        ▼
 RoomManager  ── ConcurrentHashMap<roomId, GameRoom>
        │
        ├── roomExecutor ("room-worker")     ← advanceQuestion / match flow
        └── scheduler ("question-timer")     ← question timeouts (Future)

NioGameServerMain (composition root)
  creates: HttpStatsServer, RoomManager, NioGameServer,
           WebSocketGameServer, DiscoveryBeacon
  shutdown hook → close all + roomManager.shutdown()
```

**Why separate threads?**
- Selector must stay free for all sockets.
- A 15s question wait or score/broadcast work must not stall accept/read for other players.
- Theory: **non-blocking I/O + worker pools** = scale concurrent clients without one slow turn freezing the server.

---

## 3. File-by-file: where used & why

### 3.1 `NioGameServerMain.java` — Composition Root

**Path:** `trivia-server/src/main/java/trivia/server/NioGameServerMain.java`

**What it does**
- Loads `ServerConfig`
- Constructs **one** `RoomManager`, NIO server, WS server, HTTP stats, UDP `DiscoveryBeacon`
- Starts them in a fixed order
- Registers a **JVM shutdown hook**

**Where (key lines conceptually)**
- `new RoomManager(httpStatsServer, config)` — single shared room layer
- `new NioGameServer(..., roomManager)` / `WebSocketGameServer(..., roomManager)` — same rooms for TCP + web
- `Runtime.getRuntime().addShutdownHook(...)` → `beacon.close()`, servers close, `roomManager.shutdown()`

**Why composition root?**
- One place owns object graph → no duplicate registries/pools
- Dependency direction: Main → transports → RoomManager → GameRoom
- Easy to explain: “main wires everything; rooms own game state”

**Shutdown hook theory**
- Hook runs when JVM exits (Ctrl+C, SIGTERM, normal exit)
- Call `shutdownNow()` on executors → interrupt workers, stop accepting new tasks
- Close sockets so ports are released and clients don’t hang
- Without it: orphan threads, bound ports, half-written stats

**Viva answer:**  
“I used Main as the composition root so Session/room services are created once. The shutdown hook calls `roomManager.shutdown()` which does `dispatcher.close()`, `roomExecutor.shutdownNow()`, `scheduler.shutdownNow()`, plus closing NIO/WS/HTTP/discovery.”

---

### 3.2 `RoomManager.java` — Concurrent room registry + routing

**Path:** `trivia-server/src/main/java/trivia/server/room/RoomManager.java`

**Core fields**
```text
rooms          = ConcurrentHashMap<String, GameRoom>
roomExecutor   = fixed pool ("room-worker")
scheduler      = scheduled pool ("question-timer")
dispatcher     = SessionDispatcher (ordered per connection)
sessionRegistry + HeartbeatMonitor
```

**Where used**
| Concern | Method / place |
|---------|----------------|
| Map of rooms | `rooms.put` on create; `rooms.get` on join/answer; `rooms.remove` when empty/closed |
| Offload I/O | `dispatch()` / `dispatchDisconnect()` → `SessionDispatcher` |
| Create room | `handleCreateRoom` → `new GameRoom(...)` + `rooms.put` |
| Join | `handleJoinRoom` → `room.addPlayerOrError` |
| Leave / hard remove | `handleLeaveRoom` / `hardRemovePlayer` → remove room if `playerCount()==0` or status `CLOSED` |
| Lobby for UDP | `roomSummaries()` / `totalRooms()` / `totalPlayers()` used by `DiscoveryBeacon` |
| Shutdown | `shutdown()` → heartbeat, dispatcher, `shutdownNow()` on pools |

**Why `ConcurrentHashMap` for rooms?**
- Many threads: dispatch workers, heartbeat, discovery beacon reading summaries
- Need concurrent `get`/`put`/`remove` without locking the whole map for every read
- Theory: CHM segments/bins allow concurrent readers; updates are atomic per key
- Safer than `HashMap` (not thread-safe) or one big `synchronized` on every list rooms call

**Why not delete rooms only on FINISHED?**
- Current code: empty room → `CLOSED` then `rooms.remove(roomId)`
- After match, room returns to `WAITING` for another round (see GameRoom `finishMatch`)
- Report wording “finished room deleted” ≈ “empty / closed rooms removed from the map”

**Lobby summary (report vs code)**
- Report may say `getLobbySummary()` → one string line
- **Current code:** `roomSummaries()` returns list of maps; `DiscoveryBeacon` puts them into UDP announce JSON (`setRoomSummaries`)
- Say: “Lobby summary is produced by RoomManager and consumed by the UDP beacon so clients discover live rooms.”

**Viva answer:**  
“RoomManager is the concurrent registry of GameRooms. CREATE/JOIN/LEAVE mutate the map; discovery reads summaries without blocking game turns. Commands leave the I/O thread via dispatch so the selector never runs question logic.”

---

### 3.3 `GameRoom.java` — Room lifecycle, concurrency, timers

**Path:** `trivia-server/src/main/java/trivia/server/room/GameRoom.java`

**State machine**
```text
WAITING  → host START_GAME → PLAYING
PLAYING  → last question ends → FINISHED (brief) → reset → WAITING
players empty → CLOSED (+ RoomManager removes room)
```

**Structures**
| Field | Type | Role |
|-------|------|------|
| `players` | `ConcurrentHashMap<playerId, ClientSession>` | seats in room |
| `softDisconnected` | `ConcurrentHashMap` | hold seat while reconnect window open |
| `answersThisRound` | `ConcurrentHashMap` | one answer per player per question |
| `running` | `AtomicBoolean` | match running flag |
| `lock` | `Object` | critical sections for start/answer/advance |
| `timeoutFuture` | `Future` | cancelable question deadline |

**Join rejection (explain exactly)**
In `addPlayerOrError` (synchronized):
1. Status not `WAITING` → reject (“game already started”)
2. `players.size() >= maxPlayers` → full
3. Same `playerId` already present → reject
4. Else put player, register scoreboard, broadcast

**Report said “username already taken”** — in V2 join checks **playerId already in room**; unique names are more of a lobby/HELLO concern. Prefer current behavior in viva.

**Auto-start vs host start**
- Report: “auto-starts when second player joins”
- **Current code:** host calls `START_GAME` → `startGame` → `roomExecutor.execute(this::advanceQuestion)`
- If examiner quotes the report, say: “Design intent was prompt start; implementation uses host-controlled start so mid-join doesn’t race the match thread.” Be honest.

**Empty during match**
- `removePlayer` → if `players.isEmpty()` → `cancelTimeout()`, `status=CLOSED`, `running.set(false)`
- RoomManager then `rooms.remove(roomId)`

**Question / answer path (selector never blocked)**
1. I/O enqueues ANSWER
2. Dispatch worker → `RoomManager.handleAnswer` → `GameRoom.handleAnswer`
3. Timeout callback schedules `advanceQuestion` on `roomExecutor`
4. Broadcasts happen from room/dispatch context, not selector

**CAS / race control — report vs code**

Report story (classic CAS):
```text
AtomicBoolean answered = new AtomicBoolean(false);
// first correct answer:
if (answered.compareAndSet(false, true)) { award points; end turn early }
// wrong answer: leave false so timer continues
```

Supporting shared code still shows that idea: `trivia-shared/.../TurnTimerTask.java` polls `AtomicBoolean answered`.

**Current GameRoom approach:**
- `answersThisRound.putIfAbsent`-style logic via `containsKey` then `put` **inside `synchronized (lock)`**
- First submission per player wins that player’s slot; everyone may answer; when all answered or timeout → next question
- `running.compareAndSet`-style use: `AtomicBoolean running` guards match lifecycle under concurrent leave/timeout

**How to speak CAS in viva (theory + honesty)**
- **CAS** = Compare-And-Swap: atomically “if still expectedValue, set newValue”
- Used for lock-free “only one winner” races (first correct answer, close-once, start-once)
- In this module we also use **synchronized + ConcurrentHashMap** for room-critical sections; atomics for flags
- Related CAS elsewhere in project (good to mention as same concurrency theme): session close / cleanup `compareAndSet(false,true)` so two threads don’t tear down twice

**Viva answer:**  
“Each GameRoom owns its players map and match state. Join is rejected unless WAITING and not full. Questions advance on room-worker threads; timeouts are scheduled Futures I can cancel. Shared room mutations go through a lock so answer/timeout/leave cannot corrupt round state. AtomicBoolean running marks whether the match loop should continue.”

---

### 3.4 `Player.java` — shared model

**Path:** `trivia-shared/src/main/java/trivia/shared/model/Player.java`

**Fields:** `playerId`, `playerName`, `score` (`int`)

**Where used:** shared DTO/model across modules; live scoring in V2 is primarily via `ScoreBoard` / `ScoreEntry` inside `GameRoom`.

**Report said `AtomicInteger` score**
- Theory still valid: if many threads increment score without coordination, `score++` races (lost updates)
- Fixes: `AtomicInteger.incrementAndGet()`, or synchronized scoreboard (what `ScoreBoard` does now)

**Viva answer:**  
“Player holds identity and score fields. Concurrent scoring is protected at the scoreboard/room layer so two correct answers cannot corrupt totals.”

---

## 4. Theory cheat sheet (say these words)

### ConcurrentHashMap
- Thread-safe map for concurrent readers/writers
- Per-bin locking / CAS internally — better concurrency than synchronizing every access to a plain `HashMap`
- Used for: rooms by id, players by id, answers this round, soft-disconnect flags

### AtomicInteger / AtomicBoolean
- Atomic updates without locking the whole object graph
- `get`, `set`, `incrementAndGet`, `compareAndSet`
- Good for counters and one-shot flags

### CAS (Compare-And-Set)
- Hardware-supported atomic: only succeed if value still equals expected
- Solves “check-then-act” races (two threads both think they are first)
- Classic trivia use: first correct answer flips `answered` false→true once
- Also: close-once, start-once, shutdown-once

### Multithreaded server architecture
- **I/O thread:** multiplex sockets (NIO selector)
- **Dispatch workers:** protocol/commands, FIFO per connection (`SessionDispatcher`)
- **Room workers:** advance questions / match steps
- **Scheduler:** delayed timeouts (`QuestionTimer` + `ScheduledExecutorService`)
- Goal: long game work never blocks accepting new bytes from other clients

### JVM shutdown hooks
- `Runtime.addShutdownHook`
- Best-effort cleanup on orderly shutdown
- Call `shutdownNow()` + close servers so resources are released

### Composition root
- Application entry constructs the object graph once
- Avoids circular “who creates RoomManager?”
- `NioGameServerMain` is that root

---

## 5. Walkthrough scripts (practice out loud)

### A. “Explain RoomManager”
1. Holds `ConcurrentHashMap` of `GameRoom`
2. Builds worker pools + dispatcher + heartbeat
3. `dispatch` moves work off I/O
4. CREATE puts room; JOIN validates via GameRoom; LEAVE may remove empty room
5. `roomSummaries` feeds discovery
6. `shutdown` stops pools

### B. “Explain GameRoom”
1. WAITING lobby; host starts → PLAYING on roomExecutor
2. Broadcast QUESTION; schedule timeout Future
3. ANSWER under lock; score via ScoreBoard; all-answered or timeout → next
4. GAME_OVER → publish stats → back to WAITING
5. Empty players → cancel timer, CLOSED, manager removes room

### C. “Why ConcurrentHashMap + atomics?”
1. Multiple rooms, multiple workers, discovery reading concurrently
2. CHM for keyed concurrent collections
3. Atomics/CAS for flags and single-winner races
4. Synchronized lock for multi-field room invariants (status + index + answers together)

### D. “Why Main + shutdown hook?”
1. Wire once: same RoomManager for TCP + WS + HTTP + UDP
2. Hook closes beacon/WS/NIO/HTTP then `roomManager.shutdown()`
3. Prevents thread/port leaks after Ctrl+C

---

## 6. Likely examiner questions & short answers

**Q: What happens if two players answer at the same time?**  
A: Both hit `handleAnswer` on dispatch workers; `synchronized (lock)` serializes room mutation; each player may answer once per `qIndex` via `answersThisRound`.

**Q: Why not handle ANSWER on the selector thread?**  
A: Scoring, broadcasts, and advancing questions can take time; selector must stay free for all channels.

**Q: How is a room deleted?**  
A: When last player is hard-removed/leaves and count is 0 (or status CLOSED), RoomManager removes the id from the concurrent map.

**Q: What is CAS?**  
A: Atomic compare-and-set — update only if value still equals expected; prevents double-win / double-close races.

**Q: Difference between ConcurrentHashMap and Collections.synchronizedMap?**  
A: CHM allows finer-grained concurrent access; synchronizedMap locks the whole map for every operation.

**Q: What does shutdownNow do?**  
A: Attempts to stop running tasks (interrupt) and rejects new ones — used so server exits promptly.

**Q: Report mentions AtomicInteger on Player — where is scoring safety?**  
A: In V2, `ScoreBoard` methods are `synchronized`; room answer path holds the room lock when awarding points.

---

## 7. Code anchors (open these in IDE during demo)

1. `NioGameServerMain` — construction + `addShutdownHook`
2. `RoomManager` — `rooms` field, constructor pools, `dispatch`, `handleCreateRoom`, `handleJoinRoom`, `shutdown`
3. `GameRoom` — `addPlayerOrError`, `startGame`, `handleAnswer`, `advanceQuestion`, `removePlayer`, `finishMatch`
4. `DiscoveryBeacon` — `roomManager.roomSummaries()` in UDP announce
5. `SessionDispatcher` — proves I/O offload / multithreading
6. `TurnTimerTask` — classic `AtomicBoolean` answered polling (theory demo)
7. `Player` — shared model fields

---

## 8. One-minute closing speech

“I owned multithreaded room management and the server composition root. RoomManager keeps GameRooms in a ConcurrentHashMap and routes commands through a worker dispatcher so the NIO selector never blocks on a turn. GameRoom enforces WAITING/PLAYING lifecycle, rejects invalid joins, runs questions on a room thread with cancelable timers, and removes itself when empty. NioGameServerMain wires TCP, WebSocket, HTTP, and UDP discovery to one RoomManager and uses a JVM shutdown hook with shutdownNow for clean teardown. Concurrency safety comes from ConcurrentHashMap, synchronized room critical sections, and atomic flags / CAS-style single-winner patterns.”

---

## Accuracy tip for viva

Align answers with **current code**, not only the report wording:

| Report wording | Current code |
|----------------|--------------|
| `AtomicInteger` on `Player` | `Player` has `int`; live scores via synchronized `ScoreBoard` |
| `AtomicBoolean` + CAS first correct | Room uses lock + `answersThisRound`; `TurnTimerTask` still shows the CAS-style idea |
| Auto-start on 2nd join | Host `START_GAME` |
| `getLobbySummary()` | `roomSummaries()` → UDP `DiscoveryBeacon` |
| Delete finished room | Empty/`CLOSED` removed; after match room resets to `WAITING` |
