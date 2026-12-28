const socket=io();
const $=id=>document.getElementById(id);
const views=['login','participant','admin'];
let role=null,participant=null,localStream=null,processedStream=null,audioContext=null,analyser=null,gateGain=null,meterFrame=null,roomCode=null,peerConnections=new Map(),remoteStreams=new Map(),timerInterval=null,endsAt=null,monitoring=false;
function show(id){views.forEach(v=>$(v).classList.toggle('hidden',v!==id));}
function cleanPeers(){for(const pc of peerConnections.values())pc.close();peerConnections.clear();remoteStreams.clear();$('remoteAudios').innerHTML='';$('monitorAudio').innerHTML='';}
function makeOutgoingStream(){
 const ctx=new (window.AudioContext||window.webkitAudioContext)();audioContext=ctx;
 const source=ctx.createMediaStreamSource(localStream);const analyserNode=ctx.createAnalyser();analyserNode.fftSize=512;
 const gain=ctx.createGain();gain.gain.value=1;source.connect(analyserNode);analyserNode.connect(gain);const dest=ctx.createMediaStreamDestination();gain.connect(dest);
 analyser=analyserNode;gateGain=gain;processedStream=dest.stream;return processedStream;
}
function applySensitivity(value){if(!analyser||!gateGain)return;const data=new Uint8Array(analyser.frequencyBinCount);const threshold=Number(value)/100*38;
 const tick=()=>{if(!analyser)return;analyser.getByteFrequencyData(data);let sum=0;for(let i=0;i<data.length;i++)sum+=data[i];const avg=sum/data.length;const open=Number(value)===0||avg>threshold;gateGain.gain.setTargetAtTime(open?1:0.025,audioContext.currentTime,0.04);let level=Math.min(100,avg*2.8);$('micMeter').style.width=level+'%';meterFrame=requestAnimationFrame(tick);};if(meterFrame)cancelAnimationFrame(meterFrame);tick();}
async function connectMic(){try{localStream=await navigator.mediaDevices.getUserMedia({audio:{echoCancellation:true,noiseSuppression:true,autoGainControl:true},video:false});makeOutgoingStream();applySensitivity(participant.sensitivity);$('micStatus').textContent='마이크가 연결되었습니다. 브라우저 마이크 표시를 확인하세요.';$('micConnect').textContent='마이크 연결 완료';$('createRoom').disabled=false;$('joinRoom').disabled=false;}catch(e){$('micStatus').textContent='마이크 연결 실패: 브라우저 권한과 HTTPS 연결을 확인하세요.';}}
function attachAudio(stream,adminMonitor=false){const audio=document.createElement('audio');audio.autoplay=true;audio.playsInline=true;audio.srcObject=stream;audio.controls=true;audio.style.width='100%';audio.style.marginTop='8px';(adminMonitor?$('monitorAudio'):$('remoteAudios')).append(audio);}
async function createPeer(peerId,initiator){if(peerConnections.has(peerId))return peerConnections.get(peerId);const pc=new RTCPeerConnection({iceServers:[{urls:'stun:stun.l.google.com:19302'},{urls:'stun:stun1.l.google.com:19302'}]});peerConnections.set(peerId,pc);
 if(localStream&&processedStream)processedStream.getTracks().forEach(t=>pc.addTrack(t,processedStream));
 else if(role==='admin')pc.addTransceiver('audio',{direction:'recvonly'});
 pc.onicecandidate=e=>{if(e.candidate)socket.emit('signal',{to:peerId,candidate:e.candidate});};
 pc.ontrack=e=>{const stream=e.streams[0];remoteStreams.set(peerId,stream);const isAdmin=role==='admin';attachAudio(stream,isAdmin);};
 pc.onconnectionstatechange=()=>{if(['failed','closed','disconnected'].includes(pc.connectionState)){pc.close();peerConnections.delete(peerId);}};
 if(initiator){const offer=await pc.createOffer();await pc.setLocalDescription(offer);socket.emit('signal',{to:peerId,description:pc.localDescription});}return pc;}
socket.on('signal',async({from,description,candidate})=>{try{let pc=peerConnections.get(from);if(!pc)pc=await createPeer(from,false);if(description){await pc.setRemoteDescription(description);if(description.type==='offer'){const answer=await pc.createAnswer();await pc.setLocalDescription(answer);socket.emit('signal',{to:from,description:pc.localDescription});}}if(candidate)await pc.addIceCandidate(candidate);}catch(e){console.warn('WebRTC signal error',e);}});
socket.on('peer-joined',()=>{/* 새 참가자가 offer를 보내므로 여기서는 대기합니다. */});socket.on('peer-left',({peerId})=>{const pc=peerConnections.get(peerId);if(pc)pc.close();peerConnections.delete(peerId);remoteStreams.delete(peerId);});
socket.on('login-result',r=>{if(!r.ok){$('participantError').textContent=r.message;return;}role='participant';participant=r.participant;$('welcome').textContent=participant.name+'님, 환영해요!';$('participantError').textContent='';show('participant');});
socket.on('admin-login-result',r=>{if(!r.ok){$('adminLoginError').textContent=r.message;return;}role='admin';$('adminLoginError').textContent='';show('admin');});
socket.on('admin-state',state=>{if(role!=='admin')return;renderAdmin(state);});
socket.on('admin-error',m=>$('adminError').textContent=m);
socket.on('sensitivity-update',({value})=>{if(participant){participant.sensitivity=value;applySensitivity(value);}});
socket.on('room-joined',async({code,peers})=>{roomCode=code;monitoring=false;show('participant');$('activeCall').classList.remove('hidden');$('callRoomLabel').textContent='방 코드: '+code;$('createRoom').disabled=true;$('joinRoom').disabled=true;$('roomCode').value=code;cleanPeers();for(const id of peers)await createPeer(id,true);});
socket.on('monitor-joined',async({code,peers})=>{roomCode=code;monitoring=true;$('monitorStatus').textContent='모니터링 연결됨 · 방 '+code;cleanPeers();for(const id of peers)await createPeer(id,true);});
socket.on('room-members',({members})=>{const html=members.map(m=>`<span class="member">${escapeHtml(m.name)}${m.admin?' · 관리자':''}</span>`).join('');if(role==='participant')$('members').innerHTML=html;});
socket.on('timer-start',({endsAt:time})=>{endsAt=time;if(role==='participant')startTimer();});
socket.on('room-ended',({reason})=>{alert(reason);finishCall();});
socket.on('room-error',m=>alert(m));
function startTimer(){if(timerInterval)clearInterval(timerInterval);const tick=()=>{const left=Math.max(0,Math.ceil((endsAt-Date.now())/1000));$('timer').textContent=String(Math.floor(left/60)).padStart(2,'0')+':'+String(left%60).padStart(2,'0');if(left===0)finishCall();};tick();timerInterval=setInterval(tick,250);}
function finishCall(){if(timerInterval)clearInterval(timerInterval);timerInterval=null;socket.emit('leave-room');roomCode=null;cleanPeers();$('activeCall').classList.add('hidden');$('createRoom').disabled=!localStream;$('joinRoom').disabled=!localStream;if(role==='admin')$('monitorStatus').textContent='모니터링 종료';}
function renderAdmin(state){$('pCount').textContent=state.participants.length+'명';$('participantsList').innerHTML=state.participants.map(p=>`<div class="person"><div><div class="person-name">${escapeHtml(p.name)}</div><div class="person-sub">참가 코드: <b>${p.code}</b></div></div><div class="rangebox"><input type="range" min="0" max="100" value="${p.sensitivity}" data-sens="${p.id}"><b>${p.sensitivity}%</b></div><button class="delete" data-delete="${p.id}">삭제</button></div>`).join('')||'<p class="hint">등록된 참가자가 없습니다.</p>';
 $('roomsList').innerHTML=state.rooms.length?state.rooms.map(r=>`<div class="room-row"><span><b>방 ${r.code}</b> · ${r.count}명 ${r.secondsLeft!==null?' · '+Math.ceil(r.secondsLeft/60)+'분 남음':''}<br><small>${r.participants.map(escapeHtml).join(', ')}</small></span><span><button class="secondary" data-monitor="${r.code}">음성 듣기</button><button class="danger" data-end="${r.code}">강제 종료</button></span></div>`).join(''):'<p class="hint">진행 중인 통화가 없습니다.</p>';
 document.querySelectorAll('[data-sens]').forEach(el=>el.oninput=()=>{el.nextElementSibling.textContent=el.value+'%';socket.emit('admin-set-sensitivity',{id:el.dataset.sens,value:el.value});});
 document.querySelectorAll('[data-delete]').forEach(el=>el.onclick=()=>{if(confirm('이 참가자 코드를 삭제할까요?'))socket.emit('admin-delete-code',{id:el.dataset.delete});});
 document.querySelectorAll('[data-monitor]').forEach(el=>el.onclick=()=>{socket.emit('admin-monitor-room',{code:el.dataset.monitor});$('monitorStatus').textContent='모니터링 연결 요청 중…';});
 document.querySelectorAll('[data-end]').forEach(el=>el.onclick=()=>{if(confirm('이 통화를 강제 종료할까요?'))socket.emit('admin-force-end',{code:el.dataset.end});});}
function escapeHtml(s){return String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
$('participantLogin').onclick=()=>socket.emit('participant-login',{code:$('participantCode').value.replace(/\D/g,'').slice(0,4)});$('participantCode').oninput=e=>e.target.value=e.target.value.replace(/\D/g,'').slice(0,4);$('participantCode').onkeydown=e=>{if(e.key==='Enter')$('participantLogin').click()};
$('adminLogin').onclick=()=>socket.emit('admin-login',{password:$('adminPassword').value});$('adminPassword').onkeydown=e=>{if(e.key==='Enter')$('adminLogin').click()};
$('micConnect').onclick=connectMic;$('createRoom').onclick=()=>{if(!$('monitorConsent').checked){alert('관리자 모니터링 가능성에 동의해야 통화방을 만들 수 있습니다.');return;}socket.emit('room-create',{monitorConsent:true});};$('joinRoom').onclick=()=>{if(!$('monitorConsent').checked){alert('관리자 모니터링 가능성에 동의해야 통화방에 입장할 수 있습니다.');return;}socket.emit('room-join',{code:$('roomCode').value.replace(/\D/g,'').slice(0,4),monitorConsent:true});};$('roomCode').oninput=e=>e.target.value=e.target.value.replace(/\D/g,'').slice(0,4);
$('leaveCall').onclick=finishCall;$('pLogout').onclick=()=>{if(roomCode)finishCall();if(localStream)localStream.getTracks().forEach(t=>t.stop());if(audioContext)audioContext.close();localStream=null;processedStream=null;analyser=null;participant=null;role=null;show('login');};
$('addCode').onclick=()=>socket.emit('admin-add-code',{name:$('newName').value});$('newName').onkeydown=e=>{if(e.key==='Enter')$('addCode').click()};$('aLogout').onclick=()=>{if(roomCode)finishCall();socket.disconnect();role=null;location.reload();};
window.addEventListener('beforeunload',()=>{if(roomCode)socket.emit('leave-room');});
