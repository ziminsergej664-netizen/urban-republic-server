import asyncio,json,math,os,time,uuid,hmac,hashlib,base64
from pathlib import Path
import asyncpg, secrets, re
from aiohttp import web
clients={}; players={}; last={}; cooldown={}; respawn={}
LIMIT=100
ROOMS={'yaroslavl':'Ярославль','red':'Red'}
room_of={}
def room_count(room): return sum(v==room for v in room_of.values())
chat_last={}
def vip_valid(token):
    secret=os.getenv('VIP_CHAT_SECRET','')
    if not secret or not isinstance(token,str) or len(token)>512: return False
    try:
        payload,sig=token.rsplit('.',1)
        expected=hmac.new(secret.encode(),payload.encode(),hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected,sig): return False
        data=json.loads(base64.urlsafe_b64decode(payload+'='*(-len(payload)%4)))
        return data.get('vip') is True and float(data['exp'])>time.time()
    except (ValueError,TypeError,KeyError,OverflowError): return False
async def chat(uid,sock,d,now):
    if now-chat_last.get(uid,-100)<1.2: return
    chat_last[uid]=now
    channel=d.get('channel','global')
    if channel not in ('global','vip'): return
    if channel=='vip' and not players[uid].get('vip'):
        await send(sock,{'type':'chat_error','channel':'vip','message':'VIP required'})
        return
    body=d.get('text',d.get('message',''))
    if not isinstance(body,str): return
    body=' '.join(body.split())[:240]
    if not body: return
    name=players[uid].get('name','Player '+uid[:6])
    await emit({'type':'chat','channel':channel,'from':uid,'name':name,'text':body,'message':body,'color':'#ffd700' if channel=='vip' else '#ffffff','time':int(time.time()*1000)},room_of[uid])
WEAPONS=[(50,.330,45,.12),(80,.600,48,.1),(22,.095,34,.17),(30,.120,48,.12),(42,.145,65,.1),(38,.120,70,.09),(95,.800,22,.24),(100,1,95,.055)]
BUILDINGS=[(i*40+a*12,j*40+b*12,5,5) for i in range(-3,4) for j in range(-3,4) for a in (-1,1) for b in (-1,1)]+[(-12,6.85,5,.02)]
def free(x,z): return abs(x)<137 and abs(z)<137 and not any(abs(x-bx)<w+.05 and abs(z-bz)<d+.05 for bx,bz,w,d in BUILDINGS)
def clear(x,z,a,d): return all(free(x+math.sin(a)*i*.25,z+math.cos(a)*i*.25) for i in range(1,math.ceil(d*4)))
async def send(sock,data):
    try: await asyncio.wait_for(sock.send_json(data),.25)
    except Exception: await sock.close()
async def emit(data,room): await asyncio.gather(*(send(s,data) for uid,s in list(clients.items()) if room_of.get(uid)==room))
async def home(r): return web.FileResponse(Path(__file__).with_name('Urban_Republic_V14.html'))
async def health(r): return web.json_response({'online':len(clients),'capacity':LIMIT,'protocol':14,'chat':True,'rooms':[{'id':k,'name':v,'online':room_count(k),'capacity':50} for k,v in ROOMS.items()],'vipChatConfigured':r.app['db'] is not None,'accountsReady':r.app['db'] is not None})
async def accounts(app):
    app['db']=None
    try:
        app['db']=await asyncpg.create_pool(os.environ['DATABASE_URL'],min_size=1,max_size=4,timeout=10)
        await app['db'].execute("""CREATE TABLE IF NOT EXISTS urban_accounts(login text PRIMARY KEY, salt text NOT NULL, password_hash text NOT NULL, vip boolean NOT NULL DEFAULT false, money bigint NOT NULL DEFAULT 500, cars jsonb NOT NULL DEFAULT '[]')""")
    except Exception:
        print('Account database unavailable',flush=True)
        if app['db']: await app['db'].close()
        app['db']=None
    yield
    if app['db']: await app['db'].close()
def password_hash(password,salt):
    return hashlib.scrypt(password.encode(),salt=bytes.fromhex(salt),n=16384,r=8,p=1).hex()
async def authenticate(app,d):
    db=app['db']
    if db is None: return None,'Database unavailable'
    name=d.get('login',''); password=d.get('password','')
    if not isinstance(name,str) or not re.fullmatch(r'[A-Za-z0-9_]{3,24}',name) or not isinstance(password,str) or not 8<=len(password)<=128: return None,'Login 3-24 letters/digits; password 8-128 characters'
    name=name.lower()
    if d.get('mode')=='register':
        salt=secrets.token_hex(16)
        digest=await asyncio.to_thread(password_hash,password,salt)
        row=await db.fetchrow('INSERT INTO urban_accounts(login,salt,password_hash) VALUES($1,$2,$3) ON CONFLICT DO NOTHING RETURNING login,vip,money',name,salt,digest)
        return (dict(row),None) if row else (None,'Login already exists')
    row=await db.fetchrow('SELECT * FROM urban_accounts WHERE login=$1',name)
    if not row or not hmac.compare_digest(await asyncio.to_thread(password_hash,password,row['salt']),row['password_hash']): return None,'Invalid login or password'
    return {k:row[k] for k in ('login','vip','money')},None
async def ws(r):
    room=r.query.get('room','yaroslavl')
    if room not in ROOMS: return web.Response(status=400,text='Unknown server')
    if room_count(room)>=50: return web.Response(status=503,text='Server full')
    uid=uuid.uuid4().hex;room_of[uid]=room
    sock=web.WebSocketResponse(heartbeat=20,max_msg_size=1024,compress=False)
    try: await sock.prepare(r)
    except BaseException:
        room_of.pop(uid,None);raise
    clients[uid]=sock;last[uid]=0;cooldown[uid]=0
    auth_required=r.query.get('account')=='1'; authenticated=False; auth_at=-100
    players[uid]={'x':0,'z':0,'a':0,'car':False,'hp':100,'kills':0,'life':0}
    try:
        await sock.send_json({'id':uid,'protocol':14,'room':room,'capacity':50})
        async for msg in sock:
            if msg.type!=web.WSMsgType.TEXT: continue
            now=time.monotonic();p=players[uid]
            try:
                d=json.loads(msg.data)
                if not isinstance(d,dict): continue
                if d.get('type')=='auth':
                    if authenticated or now-auth_at<2: continue
                    auth_at=now
                    try: account,error=await authenticate(r.app,d)
                    except Exception: account,error=None,'Database unavailable'
                    if account:
                        if any(v.get('name')==account['login'] for k,v in players.items() if k!=uid):
                            await send(sock,{'type':'auth_error','message':'Account already online'});continue
                        authenticated=True
                        p.update(name=account['login'],vip=account['vip'])
                        await send(sock,{'type':'auth_ok',**account})
                    else: await send(sock,{'type':'auth_error','message':error})
                    continue
                if auth_required and not authenticated: continue
                if d.get('type')=='chat':
                    await chat(uid,sock,d,now);continue
                if p['hp']<=0: continue
                if d.get('type')=='fire':
                    w=d['weapon'];a=float(d['a'])
                    if type(w)!=int or not 0<=w<len(WEAPONS) or not math.isfinite(a) or p['car']: continue
                    damage,delay,reach,spread=WEAPONS[w]
                    if now<cooldown[uid]: continue
                    cooldown[uid]=now+delay*.9;p['a']=a%(2*math.pi)
                    hit=None;nearest=reach
                    for tid,t in players.items():
                        if tid==uid or room_of.get(tid)!=room or t['hp']<=0: continue
                        dx,dz=t['x']-p['x'],t['z']-p['z'];dist=math.hypot(dx,dz)
                        angle=math.atan2(dx,dz)-a
                        if dist<nearest and abs(math.atan2(math.sin(angle),math.cos(angle)))<=spread and clear(p['x'],p['z'],math.atan2(dx,dz),dist): hit=tid;nearest=dist
                    if hit:
                        t=players[hit];t['hp']=max(0,t['hp']-damage)
                        if t['hp']==0: p['kills']+=1;respawn[hit]=now+3
                    await emit({'type':'shot','from':uid,'weapon':w,'x':p['x'],'z':p['z'],'a':a,'hit':hit,'distance':nearest,'hp':players[hit]['hp'] if hit else None},room)
                    continue
                if now-last[uid]<.045: continue
                x,z,a=(float(d[k]) for k in ('x','z','a'))
                if not all(map(math.isfinite,(x,z,a))) or not free(x,z): continue
                if last[uid] and math.hypot(x-p['x'],z-p['z'])>max(8,(now-last[uid])*55): continue
                p.update(x=x,z=z,a=a%(2*math.pi),car=bool(d.get('car')));last[uid]=now
            except (ValueError,TypeError,KeyError,OverflowError): continue
    finally:
        for m in (clients,players,last,cooldown,respawn,chat_last,room_of): m.pop(uid,None)
    return sock
async def broadcast(app):
    while True:
        await asyncio.sleep(.1);now=time.monotonic()
        for uid,when in list(respawn.items()):
            if now>=when:
                respawn.pop(uid,None)
                if uid in players: players[uid].update(x=0,z=0,hp=100,car=False,life=players[uid]['life']+1);last[uid]=0
        for room in ROOMS:
            if room_count(room): await emit({'players':{k:dict(v) for k,v in players.items() if room_of.get(k)==room}},room)
async def background(app):
    task=asyncio.create_task(broadcast(app));yield;task.cancel()
    try: await task
    except asyncio.CancelledError: pass
app=web.Application();app.add_routes([web.get('/',home),web.get('/health',health),web.get('/ws',ws)]);app.cleanup_ctx.append(accounts);app.cleanup_ctx.append(background)
if __name__=='__main__': web.run_app(app,host='0.0.0.0',port=int(os.getenv('PORT','8080')))
