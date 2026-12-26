// Potato League multiplayer server: room codes + state relay. The host's browser runs ball, score and clock.
const http=require('http'),{randomInt,randomUUID}=require('crypto'),{WebSocketServer}=require('ws');
const PORT=process.env.PORT||8080,MAX_ROOMS=+process.env.MAX_ROOMS||200,MAX_PLAYERS=8;
const ORIGINS=(process.env.ALLOWED_ORIGINS||'').split(',').map(s=>s.trim().replace(/\/$/,'')).filter(Boolean);
const rooms=new Map(); // code -> {host, peers: Set<ws>}
const server=http.createServer((q,r)=>{const ok=q.url==='/health';r.writeHead(ok?200:404);r.end(ok?'ok rooms='+rooms.size:'')});
const wss=new WebSocketServer({server,maxPayload:4096,verifyClient:({origin})=>!ORIGINS.length||ORIGINS.includes(origin)});
const send=(ws,m)=>{if(ws.readyState===1&&ws.bufferedAmount<65536)ws.send(JSON.stringify(m))};
function join(ws,code){const room=rooms.get(code);room.peers.add(ws);ws.code=code;send(ws,{t:'joined',code,id:ws.id})}
function leave(ws){
 const room=rooms.get(ws.code);if(!room)return;room.peers.delete(ws);ws.code=null;
 if(room.host===ws){rooms.delete([...rooms].find(e=>e[1]===room)[0]);for(const p of room.peers){p.code=null;send(p,{t:'error',msg:'The host left the match.'});p.close()}}
 else for(const p of room.peers)send(p,{t:'left',id:ws.id});
}
wss.on('connection',ws=>{
 ws.id=randomUUID().slice(0,8);ws.alive=true;ws.n=0;
 ws.on('pong',()=>ws.alive=true);ws.on('close',()=>leave(ws));ws.on('error',()=>{});
 ws.on('message',data=>{
  if(++ws.n>90)return; // per-second rate limit
  let m;try{m=JSON.parse(data)}catch{return}
  if(!m||typeof m!=='object')return;
  if(m.t==='create'&&!ws.code){
   if(rooms.size>=MAX_ROOMS)return send(ws,{t:'error',msg:'Server is full.'});
   let code;do code=String(randomInt(100000,1000000));while(rooms.has(code));
   rooms.set(code,{host:ws,peers:new Set()});join(ws,code);
  }else if(m.t==='join'&&!ws.code){
   const room=rooms.get(String(m.code));
   if(!room)return send(ws,{t:'error',msg:'No room with that code.'});
   if(room.peers.size>=MAX_PLAYERS)return send(ws,{t:'error',msg:'That room is full.'});
   join(ws,String(m.code));
  }else if(m.t==='s'&&ws.code&&m.p&&typeof m.p==='object'){
   const room=rooms.get(ws.code);if(room.host!==ws)delete m.p.h; // only the host may publish match state
   for(const p of room.peers)if(p!==ws)send(p,{t:'s',id:ws.id,p:m.p});
  }
 });
});
setInterval(()=>{for(const ws of wss.clients)ws.n=0},1000);
setInterval(()=>{for(const ws of wss.clients){if(!ws.alive){ws.terminate();continue}ws.alive=false;ws.ping()}},10000);
server.listen(PORT,()=>console.log('Potato League server on',PORT));
