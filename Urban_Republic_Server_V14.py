import asyncio,json,math,os,time,uuid
from pathlib import Path
from aiohttp import web
clients={}; players={}; last={}; cooldown={}; respawn={}
LIMIT=100
WEAPONS=[(50,.330,45,.12),(80,.600,48,.1),(22,.095,34,.17),(30,.120,48,.12),(42,.145,65,.1),(38,.120,70,.09),(95,.800,22,.24),(100,1,95,.055)]
BUILDINGS=[(i*40+a*12,j*40+b*12,5,5) for i in range(-3,4) for j in range(-3,4) for a in (-1,1) for b in (-1,1)]+[(-12,6.85,5,.02)]
def free(x,z): return abs(x)<137 and abs(z)<137 and not any(abs(x-bx)<w+.05 and abs(z-bz)<d+.05 for bx,bz,w,d in BUILDINGS)
def clear(x,z,a,d): return all(free(x+math.sin(a)*i*.25,z+math.cos(a)*i*.25) for i in range(1,math.ceil(d*4)))
async def send(sock,data):
    try: await asyncio.wait_for(sock.send_json(data),.25)
    except Exception: await sock.close()
async def emit(data): await asyncio.gather(*(send(s,data) for s in list(clients.values())))
async def home(r): return web.FileResponse(Path(__file__).with_name('Urban_Republic_V14.html'))
async def health(r): return web.json_response({'online':len(clients),'capacity':LIMIT,'protocol':14})
async def ws(r):
    if len(clients)>=LIMIT: return web.Response(status=503,text='Server full')
    sock=web.WebSocketResponse(heartbeat=20,max_msg_size=1024,compress=False);await sock.prepare(r)
    uid=uuid.uuid4().hex;clients[uid]=sock;last[uid]=0;cooldown[uid]=0
    players[uid]={'x':0,'z':0,'a':0,'car':False,'hp':100,'kills':0,'life':0}
    try:
        await sock.send_json({'id':uid,'protocol':14})
        async for msg in sock:
            if msg.type!=web.WSMsgType.TEXT: continue
            now=time.monotonic();p=players[uid]
            try:
                d=json.loads(msg.data)
                if not isinstance(d,dict): continue
                if p['hp']<=0: continue
                if d.get('type')=='fire':
                    w=d['weapon'];a=float(d['a'])
                    if type(w)!=int or not 0<=w<len(WEAPONS) or not math.isfinite(a) or p['car']: continue
                    damage,delay,reach,spread=WEAPONS[w]
                    if now<cooldown[uid]: continue
                    cooldown[uid]=now+delay*.9;p['a']=a%(2*math.pi)
                    hit=None;nearest=reach
                    for tid,t in players.items():
                        if tid==uid or t['hp']<=0: continue
                        dx,dz=t['x']-p['x'],t['z']-p['z'];dist=math.hypot(dx,dz)
                        angle=math.atan2(dx,dz)-a
                        if dist<nearest and abs(math.atan2(math.sin(angle),math.cos(angle)))<=spread and clear(p['x'],p['z'],math.atan2(dx,dz),dist): hit=tid;nearest=dist
                    if hit:
                        t=players[hit];t['hp']=max(0,t['hp']-damage)
                        if t['hp']==0: p['kills']+=1;respawn[hit]=now+3
                    await emit({'type':'shot','from':uid,'weapon':w,'x':p['x'],'z':p['z'],'a':a,'hit':hit,'distance':nearest,'hp':players[hit]['hp'] if hit else None})
                    continue
                if now-last[uid]<.045: continue
                x,z,a=(float(d[k]) for k in ('x','z','a'))
                if not all(map(math.isfinite,(x,z,a))) or not free(x,z): continue
                if last[uid] and math.hypot(x-p['x'],z-p['z'])>max(8,(now-last[uid])*55): continue
                p.update(x=x,z=z,a=a%(2*math.pi),car=bool(d.get('car')));last[uid]=now
            except (ValueError,TypeError,KeyError,OverflowError): continue
    finally:
        for m in (clients,players,last,cooldown,respawn): m.pop(uid,None)
    return sock
async def broadcast(app):
    while True:
        await asyncio.sleep(.1);now=time.monotonic()
        for uid,when in list(respawn.items()):
            if now>=when:
                respawn.pop(uid,None)
                if uid in players: players[uid].update(x=0,z=0,hp=100,car=False,life=players[uid]['life']+1);last[uid]=0
        if clients: await emit({'players':{k:dict(v) for k,v in players.items()}})
async def background(app):
    task=asyncio.create_task(broadcast(app));yield;task.cancel()
    try: await task
    except asyncio.CancelledError: pass
app=web.Application();app.add_routes([web.get('/',home),web.get('/health',health),web.get('/ws',ws)]);app.cleanup_ctx.append(background)
if __name__=='__main__': web.run_app(app,host='0.0.0.0',port=int(os.getenv('PORT','8080')))
