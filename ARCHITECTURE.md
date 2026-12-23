# Architecture

```text
React + Vite mobile web client
   | REST (JWT)                    | WebSocket /ws?matchId=demo&since=seq
   v                               v
FastAPI API ------------------ In-process WebSocket hub
   |                               ^
   v                               |
SQLite persistence <--- 3-second async ball simulator
   |
   +--> grounded match queries (Ask the Match)
   +--> optional asynchronous Gemini commentary
```

## Data model
- users: unique email, display name, password hash, role (`fan` or `admin`).
- balls: match id, monotonic sequence, innings, over/ball, batter/bowler, runs/extras/wickets/legal flag, commentary, timestamp.
- predictions: user, match, innings, over, bucket, points; unique user+match+innings+over.
- chat: user, match, display name, text, timestamp.

## Realtime and reconnect
Each ball is persisted with a monotonically increasing `seq` before it is broadcast. A client connects with `matchId` and its last processed sequence in `since`. The server replays stored rows in ascending sequence order before entering the live receive loop. In a multi-instance deployment, replace the in-process hub with Redis Pub/Sub and ensure replay/live handoff is made atomic (subscribe first, buffer live events, replay, then drain buffered events) to avoid a race.

## Trade-offs
SQLite and a single-process hub keep the demo easy to run. They are not the final scaling architecture. PostgreSQL provides concurrent durable writes; Redis distributes events between instances; a load balancer must support WebSocket upgrades and sticky routing is not a substitute for pub/sub. At 100k concurrent fans, likely pressure points are connection memory/file descriptors, broadcast fan-out, database replay reads, and AI provider rate limits. Use Redis streams/pubsub, horizontally scaled stateless API nodes, backpressure, batched score snapshots, CDN-served frontend, and asynchronous AI queues.

## Security / quality
JWT secret and admin credentials must be changed. Use HTTPS/WSS, password hashing with Argon2id, strict CORS, schema validation, durable per-user rate limiting, and a real moderation service before production.
