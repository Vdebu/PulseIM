"use strict";
const $=id=>document.getElementById(id);
const state={me:null,rooms:[],users:[],active:null,messages:new Map(),unread:new Map(),ws:null,reconnect:null,version:0,hasMore:false,register:false,retry:null,loading:false};
async function api(path,method="GET",body){
  const response=await fetch("/api"+path,{method,headers:body?{"Content-Type":"application/json"}:undefined,body:body?JSON.stringify(body):undefined,credentials:"same-origin"});
  const data=await response.json().catch(()=>({error:"服务器响应异常"}));
  if(!response.ok){const error=new Error(data.error||"请求失败");error.status=response.status;throw error}return data;
}
function element(tag,cls,text){const el=document.createElement(tag);if(cls)el.className=cls;if(text!==undefined)el.textContent=text;return el}
function avatar(name,id){const a=element("span","avatar",name.slice(0,2).toUpperCase());a.dataset.tone=String((id||0)%4);return a}
function errorText(el,error){el.textContent=error?error.message||String(error):""}
function authMode(register){state.register=register;$("auth-title").textContent=register?"创建你的账户":"欢迎回来";$("auth-subtitle").textContent=register?"注册后即可加入频道、开启私聊":"登录你的 PulseIM 账户";$("auth-submit").textContent=register?"创建账户":"登录";$("auth-question").textContent=register?"已有账户？":"还没有账户？";$("auth-toggle").textContent=register?"返回登录":"创建账户";$("password").autocomplete=register?"new-password":"current-password";errorText($("auth-error"),null)}
$("auth-toggle").onclick=()=>authMode(!state.register);
$("login-form").onsubmit=async e=>{e.preventDefault();const button=$("auth-submit");button.disabled=true;errorText($("auth-error"),null);try{const me=await api(state.register?"/register":"/login","POST",{username:$("username").value,password:$("password").value});$("password").value="";await start(me)}catch(e){errorText($("auth-error"),e)}finally{button.disabled=false}};
async function start(me){state.me=me;state.rooms=[];state.users=[];state.active=null;state.messages.clear();state.unread.clear();state.retry=null;state.hasMore=false;$("auth").hidden=true;$("workspace").hidden=false;$("my-name").textContent=me.username;$("my-avatar").textContent=me.username.slice(0,2).toUpperCase();$("message-input").value="";$("search").value="";updateSend();connect();try{await Promise.all([loadRooms(true),loadUsers()])}catch(e){errorText($("send-error"),e)}}
function stop(){state.me=null;state.version++;clearTimeout(state.reconnect);if(state.ws){state.ws.close();state.ws=null}$("workspace").hidden=true;$("auth").hidden=false;authMode(false)}
$("logout").onclick=async()=>{try{await api("/logout","POST");stop()}catch(e){errorText($("send-error"),e)}};
function connection(online){$("connection").textContent=online?"实时连接":"重新连接中";$("connection-dot").classList.toggle("offline",!online)}
function connect(){
  if(!state.me)return;clearTimeout(state.reconnect);connection(false);
  const ws=new WebSocket((location.protocol==="https:"?"wss:":"ws:")+"//"+location.host+"/api/ws");state.ws=ws;
  ws.onopen=()=>{if(state.ws!==ws)return;connection(true);loadRooms(false).catch(()=>{});loadUsers().catch(()=>{});if(state.active)refreshHistory(state.active.id,state.version,false).catch(e=>errorText($("send-error"),e))};
  ws.onmessage=e=>{if(state.ws!==ws)return;let event;try{event=JSON.parse(e.data)}catch{return}if(event.type==="rooms_changed"){loadRooms(false).catch(()=>{});return}
    if(event.type==="message"&&event.message){const m=event.message;if(state.active?.id===m.room_id){const near=nearBottom();const fresh=!state.messages.has(m.id);state.messages.set(m.id,m);if(fresh)renderMessages(near||m.sender_id===state.me.id)}else{state.unread.set(m.room_id,(state.unread.get(m.room_id)||0)+1);renderRooms();if(!state.rooms.some(r=>r.id===m.room_id))loadRooms(false).catch(()=>{})}}
  };
  ws.onclose=()=>{if(!state.me||state.ws!==ws)return;connection(false);state.reconnect=setTimeout(async()=>{try{await api("/me");connect()}catch(e){if(e.status===401)stop();else connect()}},1800)};
}
async function loadRooms(selectFirst){const rooms=await api("/rooms");if(!state.me)return;state.rooms=rooms;renderRooms();if(!state.active&&selectFirst&&rooms.length)await selectRoom(rooms[0]);}
async function loadUsers(){const users=await api("/users");if(!state.me)return;state.users=users;renderContacts()}
function renderRooms(){
  const term=$("search").value.toLowerCase();for(const [id,kind,count] of [["channels","channel","channel-count"],["directs","direct","direct-count"]]){
    const all=state.rooms.filter(r=>r.kind===kind);$(count).textContent=all.length;
    const nodes=all.filter(r=>r.name.toLowerCase().includes(term)).map(r=>{const b=element("button","room-button"+(state.active?.id===r.id?" active":""));b.type="button";b.append(element("span","room-symbol",kind==="channel"?"#":"◌"),element("span","room-label",r.name));if(state.unread.get(r.id))b.append(element("span","unread",state.unread.get(r.id)));b.onclick=()=>selectRoom(r);return b});
    if(!nodes.length)nodes.push(element("p","muted-note",term?"没有匹配会话":kind==="direct"?"选择联系人开始私聊":"暂无频道"));
    $(id).replaceChildren(...nodes)
  }
}
function renderContacts(){
  const nodes=state.users.filter(u=>u.id!==state.me.id).map(u=>{const b=element("button","contact");b.append(avatar(u.username,u.id),element("span",null,u.username));b.onclick=async()=>{try{const room=await api("/direct","POST",{user_id:u.id});await loadRooms(false);await selectRoom(room);$("contacts-panel").classList.remove("open")}catch(e){errorText($("send-error"),e)}};return b});
  if(!nodes.length)nodes.push(element("p","muted-note","暂无其他账户。可使用另一个浏览器窗口注册第二个账户进行测试。"));$("contacts").replaceChildren(...nodes)
}
$("search").oninput=renderRooms;$("refresh-users").onclick=()=>loadUsers().catch(e=>errorText($("send-error"),e));
async function selectRoom(room){
  const version=++state.version;state.active=room;state.messages.clear();state.hasMore=false;state.retry=null;state.unread.delete(room.id);$("message-input").value="";errorText($("send-error"),null);
  $("room-title").textContent=room.name;$("room-icon").textContent=room.kind==="channel"?"#":"◌";$("room-subtitle").textContent=room.kind==="channel"?"公开频道 · 所有用户可参与":"私人会话 · 仅参与者可见";
  $("message-input").placeholder="发送消息至 "+room.name;$("message-input").disabled=false;updateSend();renderRooms();renderMessages(true);
  document.querySelector(".sidebar").classList.remove("open");
  try{await refreshHistory(room.id,version,true)}catch(e){if(state.version===version)errorText($("send-error"),e)}
}
async function refreshHistory(id,version,initial){const list=await api("/rooms/"+id+"/messages?limit=50");if(state.version!==version||state.active?.id!==id)return;for(const m of list)state.messages.set(m.id,m);if(initial||state.messages.size<=50)state.hasMore=list.length===50;renderMessages(initial||nearBottom())}
function nearBottom(){const h=$("history");return h.scrollHeight-h.scrollTop-h.clientHeight<90}
const timeFormat=new Intl.DateTimeFormat("zh-CN",{hour:"2-digit",minute:"2-digit",hour12:false});
const dayFormat=new Intl.DateTimeFormat("zh-CN",{year:"numeric",month:"long",day:"numeric"});
function renderMessages(bottom){
  const wrap=$("history-inner"),h=$("history");const oldTop=h.scrollTop;const messages=[...state.messages.values()].sort((a,b)=>a.id-b.id);const nodes=[];
  if(state.hasMore&&messages.length){const more=element("button","history-more","加载更早消息");more.onclick=loadOlder;nodes.push(more)}
  if(!messages.length){const empty=element("div","empty");empty.append(element("div","empty-glyph",state.active?.kind==="channel"?"#":"◌"),element("h3",null,state.active?"对话从这里开始":"开始一段对话"),element("p",null,"发送一条消息，开启交流。"));nodes.push(empty)}
  let previousDay="";
  for(const m of messages){const date=new Date(m.created_at);const day=dayFormat.format(date);if(day!==previousDay){nodes.push(element("div","date-marker",day));previousDay=day}
    const own=m.sender_id===state.me.id;const row=element("article","message"+(own?" own":""));const body=element("div","message-body");const meta=element("div","msg-meta");meta.append(element("strong",null,own?"你":m.sender),element("time",null,timeFormat.format(date)));body.append(meta,element("div","bubble",m.content));row.append(avatar(m.sender,m.sender_id),body);nodes.push(row)}
  wrap.replaceChildren(...nodes);h.scrollTop=bottom?h.scrollHeight:oldTop;
}
async function loadOlder(){if(state.loading||!state.active||!state.messages.size)return;state.loading=true;const room=state.active.id,version=state.version;const before=Math.min(...state.messages.keys()),h=$("history"),height=h.scrollHeight;
  try{const list=await api("/rooms/"+room+"/messages?before="+before+"&limit=50");if(version!==state.version)return;for(const m of list)state.messages.set(m.id,m);state.hasMore=list.length===50;renderMessages(false);h.scrollTop+=h.scrollHeight-height}catch(e){errorText($("send-error"),e)}finally{state.loading=false}}
let sending=false;
function updateSend(){$("send").disabled=sending||!state.active||!$("message-input").value.trim()}
$("message-input").oninput=updateSend;
$("message-input").onkeydown=e=>{if(e.key==="Enter"&&!e.shiftKey&&!e.isComposing){e.preventDefault();if(!$("send").disabled)$("composer").requestSubmit()}};
$("composer").onsubmit=async e=>{e.preventDefault();if(sending||!state.active)return;const content=$("message-input").value.trim();if(!content)return;const room=state.active.id,version=state.version;
  const retry=state.retry;const key=retry&&retry.room===room&&retry.content===content?retry.key:crypto.randomUUID();state.retry={room,content,key};sending=true;updateSend();errorText($("send-error"),null);
  try{const msg=await api("/rooms/"+room+"/messages","POST",{content,client_id:key});if(state.version===version){state.messages.set(msg.id,msg);if($("message-input").value.trim()===content)$("message-input").value="";state.retry=null;renderMessages(true)}}catch(e){if(state.version===version)errorText($("send-error"),e)}finally{sending=false;updateSend()}
};
$("new-channel").onclick=()=>{$("channel-name").value="";errorText($("channel-error"),null);$("channel-dialog").showModal()};
$("cancel-channel").onclick=()=>$("channel-dialog").close();
$("channel-form").onsubmit=async e=>{e.preventDefault();const button=e.submitter;button.disabled=true;try{const room=await api("/rooms","POST",{name:$("channel-name").value});$("channel-dialog").close();await loadRooms(false);await selectRoom(room)}catch(e){errorText($("channel-error"),e)}finally{button.disabled=false}};
$("mobile-nav").onclick=()=>document.querySelector(".sidebar").classList.toggle("open");
$("mobile-contacts").onclick=()=>$("contacts-panel").classList.toggle("open");
document.addEventListener("click",e=>{if(innerWidth<=760){if(!e.target.closest(".sidebar")&&!e.target.closest("#mobile-nav"))document.querySelector(".sidebar").classList.remove("open");if(!e.target.closest(".contacts-panel")&&!e.target.closest("#mobile-contacts"))$("contacts-panel").classList.remove("open")}});
api("/me").then(start).catch(()=>{});
