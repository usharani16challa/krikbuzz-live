import os, sqlite3, asyncio, json, time, random, hashlib, secrets
from datetime import datetime, timezone
from typing import Optional
from fastapi import FastAPI, HTTPException, Depends, WebSocket, WebSocketDisconnect, Header
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, EmailStr
import jwt

DB = os.getenv("DATABASE_PATH", "krikbuzz.db")
JWT_SECRET = os.getenv("JWT_SECRET", "change-this-before-deploy")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
ADMIN_EMAIL = os.getenv("ADMIN_EMAIL", "admin@krikbuzz.local")
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "ChangeMe123!")
ALGORITHM = "HS256"

app = FastAPI(title="Krikbuzz Live API", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=os.getenv("CORS_ORIGINS", "*").split(","), allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

def db():
    c = sqlite3.connect(DB, check_same_thread=False)
    c.row_factory = sqlite3.Row
    return c

def init_db():
    c=db()
    c.executescript("""
    CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, email TEXT UNIQUE, name TEXT, password_hash TEXT, role TEXT DEFAULT 'fan');
    CREATE TABLE IF NOT EXISTS balls(id INTEGER PRIMARY KEY AUTOINCREMENT, match_id TEXT, seq INTEGER, innings INTEGER, over_no INTEGER, ball_no INTEGER, batter TEXT, bowler TEXT, runs INTEGER, extras INTEGER, wickets INTEGER, legal INTEGER, commentary TEXT, created_at TEXT, UNIQUE(match_id,seq));
    CREATE TABLE IF NOT EXISTS predictions(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, match_id TEXT, innings INTEGER, over_no INTEGER, bucket TEXT, points INTEGER DEFAULT 0, UNIQUE(user_id,match_id,innings,over_no));
    CREATE TABLE IF NOT EXISTS chat(id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, match_id TEXT, name TEXT, text TEXT, created_at TEXT);
    """)
    # Create an admin account from environment for demo/testing.
    if not c.execute("SELECT id FROM users WHERE email=?", (ADMIN_EMAIL,)).fetchone():
        c.execute("INSERT INTO users(email,name,password_hash,role) VALUES(?,?,?,?)",
                  (ADMIN_EMAIL,"Krikbuzz Admin",pw_hash(ADMIN_PASSWORD),"admin"))
    c.commit(); c.close()

def pw_hash(p): return hashlib.sha256(("krikbuzz:"+p).encode()).hexdigest()
def token_for(u): return jwt.encode({"sub":str(u["id"]),"role":u["role"],"exp":int(time.time())+86400*7}, JWT_SECRET, algorithm=ALGORITHM)
def current_user(authorization: Optional[str] = Header(None)):
    if not authorization or not authorization.startswith("Bearer "): raise HTTPException(401,"Bearer token required")
    try:
        d=jwt.decode(authorization[7:],JWT_SECRET,algorithms=[ALGORITHM])
        c=db(); u=c.execute("SELECT id,email,name,role FROM users WHERE id=?",(int(d["sub"]),)).fetchone(); c.close()
        if not u: raise Exception()
        return dict(u)
    except Exception: raise HTTPException(401,"Invalid or expired token")

class Signup(BaseModel):
    email: EmailStr
    password: str
    name: str
class Login(BaseModel):
    email: EmailStr
    password: str
class Prediction(BaseModel):
    innings: int
    over: int
    bucket: str
class ChatMessage(BaseModel):
    text: str
class Question(BaseModel):
    question: str

@app.on_event("startup")
async def startup():
    init_db()
    asyncio.create_task(simulator())

@app.get("/api/health")
def health(): return {"status":"ok"}

@app.post("/api/auth/signup")
def signup(x: Signup):
    if len(x.password)<8: raise HTTPException(400,"Password must be at least 8 characters")
    c=db()
    try:
        c.execute("INSERT INTO users(email,name,password_hash,role) VALUES(?,?,?,?)",(x.email.lower(),x.name,pw_hash(x.password),"fan"))
        c.commit(); u=c.execute("SELECT id,email,name,role FROM users WHERE email=?",(x.email.lower(),)).fetchone()
    except sqlite3.IntegrityError: c.close(); raise HTTPException(409,"Email already registered")
    c.close(); u=dict(u); return {"token":token_for(u),"user":u}

@app.post("/api/auth/login")
def login(x: Login):
    c=db(); u=c.execute("SELECT id,email,name,role FROM users WHERE email=? AND password_hash=?",(x.email.lower(),pw_hash(x.password))).fetchone(); c.close()
    if not u: raise HTTPException(401,"Incorrect email or password")
    u=dict(u); return {"token":token_for(u),"user":u}

def ball_rows(match_id, since=0):
    c=db(); rows=c.execute("SELECT * FROM balls WHERE match_id=? AND seq>? ORDER BY seq",(match_id,since)).fetchall(); c.close()
    return [dict(r) for r in rows]

def score(match_id):
    c=db(); rows=c.execute("SELECT * FROM balls WHERE match_id=? ORDER BY seq",(match_id,)).fetchall(); c.close()
    runs=sum(r["runs"]+r["extras"] for r in rows); wkts=sum(r["wickets"] for r in rows); legal=sum(r["legal"] for r in rows)
    overs=f"{legal//6}.{legal%6}"; rr=round(runs/(legal/6),2) if legal else 0
    return {"runs":runs,"wickets":wkts,"overs":overs,"run_rate":rr,"legal_balls":legal}

@app.get("/api/matches")
def matches():
    return [{"id":"demo","title":"Krikbuzz Live Demo","status":"live",**score("demo")}]

@app.get("/api/matches/{match_id}/balls")
def get_balls(match_id: str, since: int=0):
    return {"balls":ball_rows(match_id,since)}

@app.get("/api/matches/{match_id}/score")
def get_score(match_id: str): return score(match_id)

class Hub:
    def __init__(self): self.clients={}
    async def connect(self, match_id, ws):
        await ws.accept(); self.clients.setdefault(match_id,set()).add(ws)
    def disconnect(self, match_id, ws):
        self.clients.get(match_id,set()).discard(ws)
    async def broadcast(self, match_id, payload):
        dead=[]
        for ws in list(self.clients.get(match_id,set())):
            try: await ws.send_text(json.dumps(payload))
            except Exception: dead.append(ws)
        for ws in dead: self.disconnect(match_id,ws)
hub=Hub()

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket, matchId: str="demo", since: int=0):
    await hub.connect(matchId,ws)
    try:
        # Replay persisted events first; then live messages are sent by the simulator.
        for b in ball_rows(matchId,since):
            await ws.send_text(json.dumps({"type":"ball",**b,"score":score(matchId)}))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect: hub.disconnect(matchId,ws)
    except Exception: hub.disconnect(matchId,ws)

def bucket_for(total):
    return "0-5" if total<=5 else ("6-10" if total<=10 else "11+")

@app.post("/api/matches/{match_id}/predictions")
def predict(match_id: str, x: Prediction, user=Depends(current_user)):
    if x.bucket not in ("0-5","6-10","11+"): raise HTTPException(422,"Invalid bucket")
    c=db()
    # Current innings/over is derived from the last legal delivery.
    last=c.execute("SELECT innings,over_no,ball_no FROM balls WHERE match_id=? ORDER BY seq DESC LIMIT 1",(match_id,)).fetchone()
    current_over=(last["over_no"] if last else 0)
    current_innings=(last["innings"] if last else 1)
    # Over predictions lock as soon as the first ball of that over exists.
    if x.innings!=current_innings or x.over<=current_over: c.close(); raise HTTPException(409,"Prediction window is locked")
    try:
        c.execute("INSERT INTO predictions(user_id,match_id,innings,over_no,bucket) VALUES(?,?,?,?,?)",(user["id"],match_id,x.innings,x.over,x.bucket)); c.commit()
    except sqlite3.IntegrityError: c.close(); raise HTTPException(409,"One prediction per over")
    c.close(); return {"status":"saved"}

@app.get("/api/matches/{match_id}/leaderboard")
def leaderboard(match_id: str):
    c=db(); rows=c.execute("SELECT u.name, SUM(p.points) points, COUNT(p.id) predictions FROM predictions p JOIN users u ON u.id=p.user_id WHERE p.match_id=? GROUP BY u.id ORDER BY points DESC, predictions DESC",(match_id,)).fetchall(); c.close()
    return {"leaderboard":[dict(r) for r in rows]}

def moderate(text):
    terms=["kill yourself","hate speech slur","go die","threaten to kill"]
    return any(t in text.lower() for t in terms)

@app.post("/api/matches/{match_id}/chat")
def post_chat(match_id: str, x: ChatMessage, user=Depends(current_user)):
    t=x.text.strip()
    if not t or len(t)>500: raise HTTPException(400,"Message must be 1–500 characters")
    if moderate(t): raise HTTPException(422,"Message blocked by moderation")
    c=db(); recent=c.execute("SELECT COUNT(*) n FROM chat WHERE user_id=? AND created_at>=?",(user["id"],datetime.now(timezone.utc).timestamp()-10)).fetchone()["n"]
    # created_at is ISO text; use a separate recent-count query based on parsed timestamp below.
    rows=c.execute("SELECT created_at FROM chat WHERE user_id=? ORDER BY id DESC LIMIT 5",(user["id"],)).fetchall()
    if len(rows)>=5:
        try:
            if (datetime.now(timezone.utc)-datetime.fromisoformat(rows[-1]["created_at"])).total_seconds()<10:
                c.close(); raise HTTPException(429,"Rate limit: 5 messages per 10 seconds")
        except ValueError: pass
    now=datetime.now(timezone.utc).isoformat()
    c.execute("INSERT INTO chat(user_id,match_id,name,text,created_at) VALUES(?,?,?,?,?)",(user["id"],match_id,user["name"],t,now)); c.commit()
    item=dict(c.execute("SELECT id,name,text,created_at FROM chat WHERE id=last_insert_rowid()").fetchone()); c.close()
    # Chat is broadcast as a distinct event to connected clients.
    try: asyncio.get_running_loop().create_task(hub.broadcast(match_id,{"type":"chat",**item}))
    except RuntimeError: pass
    return item

@app.get("/api/matches/{match_id}/chat")
def get_chat(match_id: str):
    c=db(); rows=c.execute("SELECT id,name,text,created_at FROM chat WHERE match_id=? ORDER BY id DESC LIMIT 50",(match_id,)).fetchall(); c.close()
    return {"messages":[dict(r) for r in reversed(rows)]}

@app.post("/api/matches/{match_id}/ask")
def ask(match_id: str, x: Question):
    q=x.question.lower()
    c=db(); rows=c.execute("SELECT batter,runs,extras,wickets,over_no,ball_no FROM balls WHERE match_id=?",(match_id,)).fetchall(); c.close()
    if not rows: return {"answer":"There is not enough match data yet to answer that."}
    totals={}
    for r in rows: totals[r["batter"]]=totals.get(r["batter"],0)+r["runs"]
    if "top scorer" in q or "most runs" in q:
        name, runs=max(totals.items(),key=lambda kv:kv[1]); return {"answer":f"{name} is the top scorer with {runs} runs in the stored demo data."}
    if "total" in q or "score" in q:
        s=score(match_id); return {"answer":f"The stored score is {s['runs']}/{s['wickets']} in {s['overs']} overs."}
    return {"answer":"I can only answer questions supported by the stored match data, such as the current score or top scorer. This question is not answerable from the available data."}

@app.post("/api/matches/{match_id}/simulate")
async def simulate(match_id: str, user=Depends(current_user)):
    if user["role"]!="admin": raise HTTPException(403,"Admin only")
    await create_ball(match_id)
    return {"status":"ball_created"}

async def commentary_for(ball):
    # Optional Gemini call is deliberately detached from delivery persistence/broadcast.
    if not GEMINI_API_KEY: return f"{ball['batter']} scores {ball['runs']} run(s)."
    try:
        import urllib.request
        prompt=f"Write one concise cricket commentary line using only these facts: batter={ball['batter']}, bowler={ball['bowler']}, runs={ball['runs']}, extras={ball['extras']}, wicket={ball['wickets']}. Do not add facts."
        body=json.dumps({"contents":[{"parts":[{"text":prompt}]}]}).encode()
        req=urllib.request.Request("https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key="+GEMINI_API_KEY,data=body,headers={"Content-Type":"application/json"})
        with urllib.request.urlopen(req,timeout=3) as res: data=json.loads(res.read())
        return data["candidates"][0]["content"]["parts"][0]["text"].strip()
    except Exception: return f"{ball['batter']} scores {ball['runs']} run(s)."

async def create_ball(match_id="demo"):
    c=db(); last=c.execute("SELECT * FROM balls WHERE match_id=? ORDER BY seq DESC LIMIT 1",(match_id,)).fetchone()
    seq=(last["seq"]+1) if last else 1
    innings=last["innings"] if last else 1
    legal_count=sum(r["legal"] for r in c.execute("SELECT legal FROM balls WHERE match_id=?",(match_id,)).fetchall())
    over_no=legal_count//6; ball_no=legal_count%6+1
    # Demo-only outcome generator; wides/no-balls do not advance legal ball count.
    runs=random.choices([0,1,2,3,4,6],[25,35,12,3,17,8])[0]
    wicket=1 if random.random()<0.035 else 0
    extra=1 if random.random()<0.04 else 0
    legal=0 if extra else 1
    batter=random.choice(["A. Sharma","V. Kohli","S. Gill","R. Pant","H. Pandya"])
    bowler=random.choice(["J. Bumrah","M. Siraj","K. Yadav","A. Singh"])
    ball={"match_id":match_id,"seq":seq,"innings":innings,"over_no":over_no,"ball_no":ball_no,"batter":batter,"bowler":bowler,"runs":runs,"extras":extra,"wickets":wicket,"legal":legal}
    # Persist immediately; AI is never on the critical path.
    c.execute("INSERT INTO balls(match_id,seq,innings,over_no,ball_no,batter,bowler,runs,extras,wickets,legal,commentary,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
              (match_id,seq,innings,over_no,ball_no,batter,bowler,runs,extra,wicket,legal,"",datetime.now(timezone.utc).isoformat()))
    c.commit(); c.close()
    payload={**ball,"type":"ball","score":score(match_id)}
    await hub.broadcast(match_id,payload)
    async def add_commentary():
        line=await commentary_for(ball)
        c2=db(); c2.execute("UPDATE balls SET commentary=? WHERE match_id=? AND seq=?",(line,match_id,seq)); c2.commit(); c2.close()
        await hub.broadcast(match_id,{"type":"commentary","seq":seq,"commentary":line})
    asyncio.create_task(add_commentary())

async def simulator():
    while True:
        try: await create_ball("demo")
        except Exception as e: print("simulator error",e)
        await asyncio.sleep(3)
