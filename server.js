const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD;
if (!ADMIN_PASSWORD || ADMIN_PASSWORD.length < 10) {
  console.error('ADMIN_PASSWORD 환경변수에 10자 이상의 관리자 비밀번호를 설정하세요.');
  process.exit(1);
}
const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: false } });
const DB_FILE = path.join(__dirname, 'data.json');
const seedCodes = ['1837','2946','5172','6381','7405','8629'];
let db;
try { db = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); }
catch { db = { participants: seedCodes.map((code,i)=>({id:crypto.randomUUID(),code,name:`참가자 ${i+1}`,sensitivity:80}))}; saveDB(); }
function saveDB(){ fs.writeFileSync(DB_FILE, JSON.stringify(db,null,2)); }
const rooms = new Map();
let adminSocketId = null;
const sockets = new Map();
app.use(express.static(path.join(__dirname,'public')));
app.get('/health', (_req,res)=>res.json({ok:true}));

function roomInfo(){
  return [...rooms.entries()].map(([code,r])=>({code, participants:[...r.members.values()].filter(m=>!m.admin).map(m=>m.name), count:r.members.size, secondsLeft:r.endsAt?Math.max(0,Math.ceil((r.endsAt-Date.now())/1000)):null}));
}
function sendAdminState(){ if(adminSocketId) io.to(adminSocketId).emit('admin-state',{participants:db.participants,rooms:roomInfo()}); }
function endRoom(code,reason='통화가 종료되었습니다.'){
  const r=rooms.get(code); if(!r)return;
  if(r.timer)clearTimeout(r.timer);
  for(const sid of r.members.keys()){
    io.to(sid).emit('room-ended',{reason});
    const s=io.sockets.sockets.get(sid); if(s){s.leave(`room:${code}`);s.data.roomCode=null;}
  }
  rooms.delete(code); sendAdminState();
}
function startClockIfReady(code){
  const r=rooms.get(code); if(!r || r.endsAt || [...r.members.values()].filter(m=>!m.admin).length<2)return;
  r.endsAt=Date.now()+300000;
  io.to(`room:${code}`).emit('timer-start',{endsAt:r.endsAt});
  r.timer=setTimeout(()=>endRoom(code,'5분 통화 시간이 끝나 자동 종료되었습니다.'),300000);
  sendAdminState();
}
function validCode(code){return /^\d{4}$/.test(String(code||''));}

io.on('connection', socket=>{
  sockets.set(socket.id,socket);
  socket.on('participant-login',({code}={})=>{
    const p=db.participants.find(x=>x.code===String(code||''));
    if(!p){socket.emit('login-result',{ok:false,message:'참가자 코드가 올바르지 않습니다.'});return;}
    socket.data.participant={id:p.id,name:p.name};
    socket.emit('login-result',{ok:true,participant:{id:p.id,name:p.name,sensitivity:p.sensitivity}});
  });
  socket.on('admin-login',({password}={})=>{
    if(String(password||'')!==ADMIN_PASSWORD){socket.emit('admin-login-result',{ok:false,message:'관리자 비밀번호가 올바르지 않습니다.'});return;}
    if(adminSocketId && io.sockets.sockets.has(adminSocketId)){socket.emit('admin-login-result',{ok:false,message:'다른 창에서 관리자가 로그인 중입니다.'});return;}
    adminSocketId=socket.id; socket.data.admin=true;
    socket.emit('admin-login-result',{ok:true}); sendAdminState();
  });
  socket.on('admin-add-code',({name}={})=>{
    if(!socket.data.admin)return;
    name=String(name||'').trim().slice(0,24); if(!name){socket.emit('admin-error','참가자 이름을 입력하세요.');return;}
    let code; do{code=String(crypto.randomInt(0,10000)).padStart(4,'0');}while(db.participants.some(p=>p.code===code));
    db.participants.push({id:crypto.randomUUID(),code,name,sensitivity:80});saveDB();sendAdminState();
  });
  socket.on('admin-delete-code',({id}={})=>{
    if(!socket.data.admin)return;
    const p=db.participants.find(x=>x.id===id); if(!p)return;
    for(const [roomCode,r] of rooms){for(const [sid,m] of r.members){if(m.participantId===id)endRoom(roomCode,'관리자가 참가자 코드를 삭제하여 통화가 종료되었습니다.');}}
    db.participants=db.participants.filter(x=>x.id!==id);saveDB();sendAdminState();
  });
  socket.on('admin-set-sensitivity',({id,value}={})=>{
    if(!socket.data.admin)return;
    const p=db.participants.find(x=>x.id===id); if(!p)return;
    p.sensitivity=Math.max(0,Math.min(100,Number(value)||0));saveDB();
    for(const [code,r] of rooms)for(const [sid,m] of r.members)if(m.participantId===id)io.to(sid).emit('sensitivity-update',{value:p.sensitivity});
    sendAdminState();
  });
  socket.on('admin-force-end',({code}={})=>{if(socket.data.admin)endRoom(String(code),'관리자가 통화를 강제 종료했습니다.');});

  socket.on('room-create',({monitorConsent}={})=>{
    if(!socket.data.participant){socket.emit('room-error','먼저 참가자 로그인을 해주세요.');return;}
    if(!monitorConsent){socket.emit('room-error','관리자 모니터링 동의가 필요합니다.');return;}
    if(socket.data.roomCode){socket.emit('room-error','이미 통화방에 참여 중입니다.');return;}
    let code;do{code=String(crypto.randomInt(0,10000)).padStart(4,'0');}while(rooms.has(code));
    rooms.set(code,{members:new Map(),endsAt:null,timer:null});
    joinRoom(socket,code,false);
  });
  socket.on('room-join',({code,monitorConsent}={})=>{
    if(!socket.data.participant){socket.emit('room-error','먼저 참가자 로그인을 해주세요.');return;}
    code=String(code||''); if(!validCode(code)||!rooms.has(code)){socket.emit('room-error','통화방 코드를 확인해 주세요.');return;}
    const r=rooms.get(code); if(r.endsAt){socket.emit('room-error','이미 통화가 시작된 방입니다.');return;}
    if([...r.members.values()].filter(m=>!m.admin).length>=6){socket.emit('room-error','통화방 인원이 가득 찼습니다.');return;}
    joinRoom(socket,code,!!monitorConsent);
  });
  function joinRoom(s,code,monitorConsent){
    const r=rooms.get(code); if(!r)return;
    const p=s.data.participant;
    r.members.set(s.id,{name:p.name,participantId:p.id,admin:false,monitorConsent});
    s.data.roomCode=code;s.join(`room:${code}`);
    const peers=[...r.members.keys()].filter(id=>id!==s.id);
    s.emit('room-joined',{code,peers,participantCount:[...r.members.values()].filter(m=>!m.admin).length});
    for(const id of peers)io.to(id).emit('peer-joined',{peerId:s.id});
    io.to(`room:${code}`).emit('room-members',{members:[...r.members.values()].map(m=>({name:m.name,admin:m.admin}))});
    startClockIfReady(code);sendAdminState();
  }
  socket.on('admin-monitor-room',({code}={})=>{
    if(!socket.data.admin)return;
    code=String(code||'');const r=rooms.get(code);if(!r){socket.emit('admin-error','진행 중인 통화방을 찾을 수 없습니다.');return;}
    r.members.set(socket.id,{name:'관리자 모니터링',admin:true});socket.data.roomCode=code;socket.join(`room:${code}`);
    const peers=[...r.members.keys()].filter(id=>id!==socket.id);
    socket.emit('monitor-joined',{code,peers});
    for(const id of peers)io.to(id).emit('peer-joined',{peerId:socket.id});
    io.to(socket.id).emit('room-members',{members:[...r.members.values()].map(m=>({name:m.name,admin:m.admin}))});sendAdminState();
  });
  socket.on('signal',({to,description,candidate}={})=>{
    if(!to || !sockets.has(to))return;
    const target=sockets.get(to); if(target.data.roomCode!==socket.data.roomCode)return;
    target.emit('signal',{from:socket.id,description,candidate});
  });
  socket.on('leave-room',()=>leaveCurrent(socket));
  function leaveCurrent(s){
    const code=s.data.roomCode;if(!code)return;
    const r=rooms.get(code);if(r){r.members.delete(s.id);s.leave(`room:${code}`);s.data.roomCode=null;
      for(const id of r.members.keys())io.to(id).emit('peer-left',{peerId:s.id});
      if([...r.members.values()].filter(m=>!m.admin).length===0){if(r.timer)clearTimeout(r.timer);rooms.delete(code);}else if(!r.endsAt && [...r.members.values()].filter(m=>!m.admin).length<2){/* wait for another participant */}
      io.to(`room:${code}`).emit('room-members',{members:[...r.members.values()].map(m=>({name:m.name,admin:m.admin}))});sendAdminState();}
  }
  socket.on('disconnect',()=>{
    leaveCurrent(socket);sockets.delete(socket.id);
    if(adminSocketId===socket.id)adminSocketId=null;
    sendAdminState();
  });
});
server.listen(PORT,()=>console.log(`VOICE FX listening on ${PORT}`));
