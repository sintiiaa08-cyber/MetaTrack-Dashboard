// MetaTrack Dashboard - MQTT, pemrosesan sinyal, lokalisasi, dan laporan percobaan
const $=s=>document.querySelector(s);
const IDS=['1','2','3'];
const COL=['#0b5aa6','#1b8a5a','#d98a00'];
const W=1.5,HP=0.6,STEP=0.02,NX=76,NY=31,KAPPA=2.377e-3,SMIN=5e-3,RHO=0.10,D=Math.hypot(W,HP);
const DEF={host:'wss://broker.emqx.io:8084/mqtt',user:'Sintia',pass:'',prefix:'metatrack-2007',Vc:5,RL:20,Nb:10,ver:2,u:1,H:0.05,z:0.10,py:0.08,qy:0.9,pz:0.05,qz:0.8,
  nodes:{1:{x:.45,y:.15},2:{x:.6,y:.45},3:{x:.9,y:.25}}};
let cfg=JSON.parse(JSON.stringify(DEF));
try{const s=JSON.parse(localStorage.getItem('mt_cfg')||'null');if(s){if(s.ver!==DEF.ver)delete s.Nb;cfg=Object.assign(cfg,s);cfg.ver=DEF.ver}}catch(e){}
const save=()=>{try{localStorage.setItem('mt_cfg',JSON.stringify(cfg))}catch(e){}};
const num=k=>parseFloat(cfg[k]);
// baseline disimpan di browser (berlaku 30 menit) supaya muat ulang halaman tidak perlu rekam ulang
const BK='mt_base',BTTL=30*60*1000;
const loadB=()=>{try{return JSON.parse(localStorage.getItem(BK)||'{}')}catch(e){return{}}};
const saveB=n=>{try{const b=loadB();b[n.id]={r0:n.r0,mu:n.mu,vr:n.vr,t:Date.now()};localStorage.setItem(BK,JSON.stringify(b))}catch(e){}};
const dropB=id=>{try{const b=loadB();if(id)delete b[id];else Object.keys(b).forEach(k=>delete b[k]);localStorage.setItem(BK,JSON.stringify(b))}catch(e){}};
const f=(x,d=1)=>(x==null||isNaN(x))?'–':Number(x).toFixed(d);
const fu=(x,d,u)=>(x==null||isNaN(x))?'–':Number(x).toFixed(d)+' '+u;
const mean=a=>a.reduce((s,v)=>s+v,0)/a.length;
const sd=a=>{const m=mean(a);return Math.sqrt(mean(a.map(v=>(v-m)**2)))};
const ccss=n=>getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const esc=s=>String(s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));

// ---------- pengaturan ----------
['host','user','pass','prefix','Vc','RL','Nb','H','z','py','qy','pz','qz','u'].forEach(k=>{
  const el=$('#'+k);el.value=cfg[k];
  el.addEventListener('change',()=>{cfg[k]=el.type==='number'?parseFloat(el.value):el.value;save()});
});
const st={};
function getNode(id){
  if(st[id])return st[id];
  const c=cfg.nodes[id]||(cfg.nodes[id]={x:0.5,y:0.3});
  st[id]={id,col:COL[(parseInt(id)-1)%COL.length]||COL[0],base:[],hist:[],lat:[],nrec:0,closed:0,first:null,last:null,restarts:0,rej:0,rx:null,status:'?',r0:null,e:0,alarm:false};
  const tr=document.createElement('tr');
  tr.innerHTML=`<td>${id}</td>`+['x','y','a','b'].map(k=>`<td><input data-n="${id}" data-k="${k}" type="number" step="any" value="${c[k]??''}"></td>`).join('');
  tr.querySelectorAll('input').forEach(i=>i.addEventListener('change',()=>{
    const v=parseFloat(i.value);cfg.nodes[i.dataset.n][i.dataset.k]=isNaN(v)?null:v;save();
    if((i.dataset.k==='a'||i.dataset.k==='b')&&st[i.dataset.n])resetNode(st[i.dataset.n]);
  }));
  $('#nt').appendChild(tr);
  const b=loadB()[id];
  if(b&&b.r0&&Date.now()-b.t<BTTL){const n=st[id];n.r0=b.r0;n.mu=b.mu;n.vr=b.vr;n.sb=Math.max(Math.sqrt(b.vr),0.01*b.mu)}
  return st[id];
}
IDS.forEach(getNode);
const nc=n=>cfg.nodes[n.id];

// ---------- percobaan (data mentah untuk laporan) ----------
let EX=null,VIEW=null;const HIST=[];
function expStat(n,d,now){
  if(!EX)return;
  const s=EX.st[n.id]||(EX.st[n.id]={nrec:0,closed:0,first:null,last:null,restarts:0,ls:0,lc:0,peak:null,u:''});
  if(s.last!=null&&d.seq<s.last){s.closed+=s.last-s.first+1;s.first=d.seq;s.restarts++}
  if(s.first==null)s.first=d.seq;
  s.last=d.seq;s.nrec++;
  if(d.t_ms){s.ls+=now-d.t_ms;s.lc++}
}
function rec(n,now,k,s){
  if(!EX)return;
  const cal=(nc(n).a&&nc(n).b)?1:0;
  EX.rows.push({t:now,n:n.id,q:n.seq,v:n.v,r:k==='Ditolak'?null:n.rs,s:s==null?null:s,c:cal,k});
  const x=EX.st[n.id];
  if(s!=null){x.u=cal?'ppm':'G';if(x.peak==null||s>x.peak)x.peak=s}
  if(k==='Alarm'&&!EX.alarmT){EX.alarmT=now;EX.alarmNodes=Object.values(st).filter(m=>m.alarm).map(m=>m.id).join(', ')}
}

// ---------- pemrosesan paket ----------
function sig(n,rs){const c=nc(n);return(c.a&&c.b)?Math.pow(rs/(c.a*n.r0),1/c.b):n.r0/rs}
function onData(d){
  const id=String(d.node);if(!IDS.includes(id))return;
  const n=getNode(id),now=Date.now();
  if(n.last===d.seq)return;
  if(n.last!=null&&d.seq<n.last){n.closed+=n.last-n.first+1;n.first=d.seq;n.restarts++}
  if(n.first==null)n.first=d.seq;
  n.last=d.seq;n.nrec++;n.rx=now;n.seq=d.seq;
  expStat(n,d,now);
  if(d.t_ms)n.lat=n.lat.concat(now-d.t_ms).slice(-20);
  if(d.t!=null){n.T=d.t;n.Hm=d.h}
  const Vc=num('Vc');n.v=d.v;
  if(d.v<0.01||d.v>Vc-0.01){n.rej++;rec(n,now,'Ditolak',null);return}
  n.rs=num('RL')*1000*(Vc-d.v)/d.v;
  if(n.r0==null){
    n.base.push(n.rs);rec(n,now,'Baseline',null);
    if(n.base.length>=num('Nb')){
      n.r0=mean(n.base);const s=n.base.map(r=>sig(n,r));
      n.mu=mean(s);n.vr=Math.pow(sd(s),2);n.sb=Math.max(Math.sqrt(n.vr),0.01*n.mu);n.base=[];n.hist=[];n.up=0;n.dn=0;saveB(n);
    }
    return;
  }
  n.s=sig(n,n.rs);n.hist.push({t:now,s:n.s});if(n.hist.length>400)n.hist.shift();
  // alarm cepat: 2 sampel berturut-turut di atas 3σ, atau 1 sampel lonjakan di atas 6σ
  const thr=n.mu+3*n.sb;
  n.up=n.s>thr?(n.up||0)+1:0;n.dn=n.s<=thr?(n.dn||0)+1:0;
  if(!n.alarm){if(n.up>=2||n.s>n.mu+6*n.sb)n.alarm=true}
  else if(n.dn>=3)n.alarm=false;
  // baseline ikut menyesuaikan pelan-pelan saat udara bersih (drift suhu/kelembapan)
  if(!n.alarm&&n.s<n.mu+2*n.sb){const d=n.s-n.mu;n.mu+=0.01*d;n.vr=0.99*n.vr+0.01*d*d;n.sb=Math.max(Math.sqrt(n.vr),0.01*n.mu)}
  const h=n.hist.slice(-3).map(p=>p.s);
  n.e=h.reduce((a,v)=>a+Math.max(v-n.mu,0),0)/h.length;
  rec(n,now,n.alarm?'Alarm':'Normal',n.s);
}
function resetNode(n){n.r0=null;n.base=[];n.hist=[];n.alarm=false;n.e=0;n.s=null;n.up=0;n.dn=0;dropB(n.id)}
function rebase(){Object.values(st).forEach(resetNode)}

// ---------- lokalisasi ----------
let R=null;
function localize(act){
  const r={};const E=act.map(n=>n.e),sum=E.reduce((a,b)=>a+b,0);
  const hi=act[E.indexOf(Math.max(...E))];
  r.hi=[nc(hi).x,nc(hi).y];
  if(sum>0)r.ce=[act.reduce((a,n,i)=>a+E[i]*nc(n).x,0)/sum,act.reduce((a,n,i)=>a+E[i]*nc(n).y,0)/sum];
  const u=num('u');
  const ready=act.length>=3&&act.every(n=>nc(n).a&&nc(n).b)&&u>0;
  if(!ready){r.why=act.length<3?'Node aktif kurang dari 3.':u>0?'Koefisien a dan b belum diisi untuk semua node aktif.':'Kecepatan angin belum diisi.';return r}
  const c=E.map(e=>KAPPA*e),H=num('H'),z=num('z'),py=num('py'),qy=num('qy'),pz=num('pz'),qz=num('qz');
  const sn=Math.max(KAPPA*mean(act.map(n=>n.sb)),SMIN,RHO*Math.max(...c));
  const Jm=new Float32Array(NX*NY),Qm=new Float32Array(NX*NY);let jmin=1e99;
  for(let ix=0;ix<NX;ix++)for(let iy=0;iy<NY;iy++){
    const xs=ix*STEP,ys=iy*STEP;let sgc=0,sg2=0;const g=act.map(n=>{
      const dx=nc(n).x-xs;if(dx<=0.02)return 0;const dy=nc(n).y-ys;
      const sy=py*Math.pow(dx,qy),sz=pz*Math.pow(dx,qz);
      return Math.exp(-dy*dy/(2*sy*sy))/(2*Math.PI*u*sy*sz)*(Math.exp(-((z-H)**2)/(2*sz*sz))+Math.exp(-((z+H)**2)/(2*sz*sz)));
    });
    g.forEach((gi,i)=>{sgc+=gi*c[i];sg2+=gi*gi});
    const q=sg2>0?Math.max(0,sgc/sg2):0;let J=0;g.forEach((gi,i)=>{J+=(c[i]-q*gi)**2});
    const k=ix*NY+iy;Jm[k]=J;Qm[k]=q;if(J<jmin)jmin=J;
  }
  const P=new Float32Array(NX*NY);let Z=0,best=0;
  for(let k=0;k<P.length;k++){P[k]=Math.exp(-(Jm[k]-jmin)/(2*sn*sn));Z+=P[k]}
  for(let k=0;k<P.length;k++){P[k]/=Z;if(P[k]>P[best])best=k}
  r.P=P;r.pm=P[best];r.gpm=[Math.floor(best/NY)*STEP,(best%NY)*STEP];r.Q=Qm[best];r.conf=P[best];r.n=act.length;
  return r;
}

// ---------- tampilan ----------
function tick(){
  const now=Date.now(),all=Object.values(st);
  all.forEach(n=>{n.silent=!n.rx||now-n.rx>10000});
  const act=all.filter(n=>!n.silent&&n.r0!=null);
  const al=act.some(n=>n.alarm);
  R=al?localize(act):null;
  if(EX){
    EX.tx=parseFloat($('#tx').value);EX.ty=parseFloat($('#ty').value);EX.u=num('u');
    if(R)EX.res={hi:R.hi,ce:R.ce,gpm:R.gpm,Q:R.Q,conf:R.conf,n:R.n,why:R.why};
  }
  drawHero(all,act);drawChips(all);drawDetail(all);drawRes();drawMap(act);drawChart(all);
  if(EX&&R)EX.imgMap=$('#map').toDataURL('image/png');
  drawReport();
}
// perbarui tampilan segera saat paket masuk (dibatasi 4x per detik), tidak menunggu tick berkala
let pend=false;
function sched(){if(pend)return;pend=true;setTimeout(()=>{pend=false;tick()},250)}
function nodeState(n){
  if(!n.rx)return['no','Belum ada data'];
  if(n.silent)return['sil','Diam >10 s'];
  if(n.status==='offline')return['off','Offline'];
  if(n.r0==null)return['on','Baseline '+n.base.length+'/'+num('Nb')];
  if(n.alarm)return['off','Alarm'];
  return['on','Normal'];
}
function drawHero(all,act){
  const linked=cl&&cl.connected,alN=act.filter(n=>n.alarm).map(n=>n.id),Nb=num('Nb');
  let cls='',t,s='',pct=null;
  if(alN.length){cls='al';t='Kebocoran terdeteksi';s='Node '+alN.join(', ');if(R&&R.why)s+=' · inversi GPM belum aktif'}
  else if(!linked){cls='idle';t='Belum terhubung';s='Klik Hubungkan untuk mulai'}
  else if(!all.some(n=>n.rx)){cls='idle';t='Menunggu data';s='Terhubung ke broker'}
  else if(all.some(n=>n.rx&&n.r0==null)){
    const w=all.filter(n=>n.rx&&n.r0==null),mn=Math.min(...w.map(n=>n.base.length));
    cls='wait';t='Menyiapkan baseline';s='Jangan lepaskan gas · '+mn+' dari '+Nb+' sampel';pct=mn/Nb*100}
  else{t='Normal';s='Semua sinyal di bawah ambang'}
  if(EX)s+=(s?' · ':'')+'Merekam '+EX.label;
  $('#hero').className='card hero '+cls;
  $('#stT').textContent=t;$('#stS').textContent=s;
  $('#stB').hidden=pct==null;if(pct!=null)$('#stB i').style.width=Math.min(100,pct)+'%';
  let pos='–',lab='Estimasi sumber',q='–';
  if(R){const m=R.gpm?['Inversi GPM',R.gpm]:R.ce?['Weighted centroid',R.ce]:['Node tertinggi',R.hi];
    pos=f(m[1][0],2)+', '+f(m[1][1],2)+' m';lab='Estimasi · '+m[0];if(R.gpm)q=f(R.Q*1000,2)+' mg/s'}
  $('#mxL').textContent=lab;$('#mxP').textContent=pos;$('#mxQ').textContent=q;
  $('#mxN').textContent=all.filter(n=>!n.silent).length+' / '+all.length;
}
function drawChips(all){
  $('#chips').innerHTML=all.map(n=>{
    const cal=nc(n).a&&nc(n).b,[cls,lbl]=nodeState(n);
    const v=n.s!=null?f(n.s,cal?0:2)+' '+(cal?'ppm':'G'):'–';
    return `<div class="chip ${n.alarm?'al':''}"><i class="nd" style="background:${n.col}"></i><div><b>Node ${n.id}</b><small class="${cls}">${lbl}</small></div><span class="v">${v}</span></div>`}).join('');
}
function drawDetail(all){
  const rows=all.map(n=>{
    const exp=n.closed+(n.first==null?0:n.last-n.first+1),pl=exp?(exp-n.nrec)/exp*100:null;
    const cal=nc(n).a&&nc(n).b,[cls,lbl]=nodeState(n);
    const sg=n.s!=null?f(n.s,cal?0:3)+(cal?' ppm':' G'):'–';
    return `<tr class="${n.alarm?'alr':''}"><td><b style="color:${n.col}">Node ${n.id}</b></td><td><span class="dot ${cls}"></span>${lbl}</td><td>${sg}</td><td>${fu(n.v,3,'V')}</td><td>${n.rs!=null?fu(n.rs/1000,2,'kΩ'):'–'}</td><td>${n.r0?fu(n.r0/1000,2,'kΩ'):'–'}</td><td>${pl==null?'–':f(pl,1)+' %'}${n.restarts?' (restart '+n.restarts+')':''}</td><td>${n.rej?n.rej:'–'}</td><td>${n.lat.length?fu(mean(n.lat),0,'ms'):'–'}</td></tr>`}).join('');
  $('#cards').innerHTML='<table><thead><tr><th>Node</th><th>Status</th><th>Sinyal</th><th>Tegangan</th><th>Rs</th><th>R0</th><th>Packet loss</th><th>Ditolak</th><th>Latensi</th></tr></thead><tbody>'+rows+'</tbody></table>';
  $('#env').textContent=all.filter(n=>n.T!=null).map(n=>'Node '+n.id+': '+f(n.T)+' °C, RH '+f(n.Hm)+' %').join('   ');
}
const errT=(p,t,y)=>(p&&!isNaN(t)&&!isNaN(y))?Math.hypot(p[0]-t,p[1]-y)/D*100:null;
function err(p){return errT(p,parseFloat($('#tx').value),parseFloat($('#ty').value))}
function drawRes(){
  const rows=[['Node tertinggi',R&&R.hi],['Weighted centroid',R&&R.ce],['Inversi GPM',R&&R.gpm]];
  $('#res').innerHTML='<tr><th>Metode</th><th>Posisi (x, y)</th><th>e_loc</th></tr>'+rows.map(([n,p])=>{const e=err(p);
    return `<tr><td>${n}</td><td>${p?f(p[0],2)+', '+f(p[1],2)+' m':'–'}</td><td>${e==null?'–':f(e,1)+' %'}</td></tr>`}).join('')+
    `<tr><td>Laju emisi Q̂</td><td colspan="2">${R&&R.Q!=null?f(R.Q*1000,3)+' mg/s':'–'}</td></tr><tr><td>Confidence</td><td colspan="2">${R&&R.conf!=null?f(R.conf*100,1)+' %':'–'}</td></tr>`;
  $('#resnote').textContent=!R?'Lokalisasi berjalan setelah alarm aktif.':R.why?('Inversi GPM belum berjalan: '+R.why):('Inversi memakai '+R.n+' node aktif. Target desain e_loc < 20 % dari diagonal ('+f(D,2)+' m). e_loc muncul bila posisi sumber asli diisi di halaman Laporan.');
}
function drawMap(act){
  const cv=$('#map'),g=cv.getContext('2d'),s=cv.width/W;cv.height=HP*s;
  g.fillStyle=ccss('--plate');g.fillRect(0,0,cv.width,cv.height);
  g.strokeStyle=ccss('--line');g.lineWidth=1;
  for(let x=0;x<=W;x+=0.25){g.beginPath();g.moveTo(x*s,0);g.lineTo(x*s,cv.height);g.stroke()}
  for(let y=0;y<=HP;y+=0.1){g.beginPath();g.moveTo(0,y*s);g.lineTo(cv.width,y*s);g.stroke()}
  if(R&&R.P){const a=ccss('--alarm');g.fillStyle=a;
    for(let ix=0;ix<NX;ix++)for(let iy=0;iy<NY;iy++){const p=R.P[ix*NY+iy]/R.pm;if(p<0.02)continue;g.globalAlpha=Math.min(0.9,p*0.9);g.fillRect((ix*STEP-STEP/2)*s,(iy*STEP-STEP/2)*s,STEP*s,STEP*s)}
    g.globalAlpha=1}
  g.fillStyle=ccss('--mute');g.font='13px sans-serif';g.fillText('angin → +x',10,18);
  g.strokeStyle=ccss('--mute');g.beginPath();g.moveTo(10,26);g.lineTo(80,26);g.lineTo(73,21);g.moveTo(80,26);g.lineTo(73,31);g.stroke();
  Object.values(st).forEach(n=>{const c=nc(n);g.fillStyle=n.col;g.globalAlpha=n.silent?0.35:1;g.beginPath();g.arc(c.x*s,c.y*s,9,0,7);g.fill();g.fillStyle='#fff';g.font='bold 11px sans-serif';g.textAlign='center';g.fillText(n.id,c.x*s,c.y*s+4);g.textAlign='left';if(n.alarm){g.strokeStyle=ccss('--alarm');g.lineWidth=2;g.beginPath();g.arc(c.x*s,c.y*s,15,0,7);g.stroke()}g.globalAlpha=1});
  const ink=ccss('--ink');g.lineWidth=2;
  const P=p=>[p[0]*s,p[1]*s];
  if(R&&R.hi){const[x,y]=P(R.hi);g.strokeStyle=ink;g.strokeRect(x-13,y-13,26,26)}
  if(R&&R.ce){const[x,y]=P(R.ce);g.strokeStyle=ink;g.beginPath();g.moveTo(x,y-14);g.lineTo(x+13,y+10);g.lineTo(x-13,y+10);g.closePath();g.stroke()}
  if(R&&R.gpm){const[x,y]=P(R.gpm);g.strokeStyle=ink;g.fillStyle=ccss('--alarm');g.beginPath();g.moveTo(x,y-14);g.lineTo(x+14,y);g.lineTo(x,y+14);g.lineTo(x-14,y);g.closePath();g.fill();g.stroke()}
  const tx=parseFloat($('#tx').value),ty=parseFloat($('#ty').value);
  if(!isNaN(tx)&&!isNaN(ty)){const x=tx*s,y=ty*s;g.strokeStyle=ink;g.beginPath();g.moveTo(x-9,y-9);g.lineTo(x+9,y+9);g.moveTo(x+9,y-9);g.lineTo(x-9,y+9);g.stroke()}
}
function drawChart(all){
  const cv=$('#chart'),g=cv.getContext('2d'),w=cv.width,h=cv.height,now=Date.now(),T=300000,pad=40;
  g.clearRect(0,0,w,h);
  const pts=all.flatMap(n=>n.hist.filter(p=>p.t>now-T).map(p=>p.s));
  g.fillStyle=ccss('--mute');g.font='12px sans-serif';
  if(!pts.length){g.fillText('Belum ada data sinyal. Grafik muncul setelah baseline selesai.',pad,h/2);$('#clg').innerHTML='';return}
  let lo=Math.min(...pts),hi=Math.max(...pts);if(hi-lo<1e-9){hi=lo+1}
  const Y=v=>h-18-(v-lo)/(hi-lo)*(h-30),X=t=>pad+(t-(now-T))/T*(w-pad-8);
  g.strokeStyle=ccss('--line');g.beginPath();g.moveTo(pad,Y(lo));g.lineTo(w,Y(lo));g.moveTo(pad,Y(hi));g.lineTo(w,Y(hi));g.stroke();
  g.fillText(f(hi,2),2,Y(hi)+4);g.fillText(f(lo,2),2,Y(lo));
  all.forEach(n=>{const p=n.hist.filter(q=>q.t>now-T);if(!p.length)return;g.strokeStyle=n.col;g.lineWidth=2;g.beginPath();p.forEach((q,i)=>i?g.lineTo(X(q.t),Y(q.s)):g.moveTo(X(q.t),Y(q.s)));g.stroke()});
  $('#clg').innerHTML=all.map(n=>`<span><i class="sw" style="background:${n.col}"></i>Node ${n.id}</span>`).join('');
}

// ---------- laporan percobaan ----------
const fp=(x,d=1)=>(x==null||isNaN(x))?'-':Number(x).toFixed(d);
const p2=n=>String(n).padStart(2,'0');
const fmtT=ms=>{const d=new Date(ms);return p2(d.getHours())+':'+p2(d.getMinutes())+':'+p2(d.getSeconds())};
const fmtD=ms=>{const d=new Date(ms);return d.getFullYear()+'-'+p2(d.getMonth()+1)+'-'+p2(d.getDate())+' '+fmtT(ms)};
const durS=s=>Math.floor(s/60)+' mnt '+Math.round(s%60)+' dtk';
const liveCal=()=>{const o={};IDS.forEach(id=>o[id]={r0:st[id].r0});return o};
const RAWHEAD=['No','Waktu','t (dtk)','Node','Seq','Tegangan (V)','Rs (kOhm)','Sinyal','Status'];
const rowCells=(ex,r,no)=>[no,fmtT(r.t),fp((r.t-ex.t0)/1000,0),r.n,r.q,fp(r.v,3),r.r==null?'-':fp(r.r/1000,2),r.s==null?'-':fp(r.s,r.c?0:3)+(r.c?' ppm':' G'),r.k];

function report(ex){
  const end=ex.end||Date.now(),cal=ex.end?ex.cal:liveCal(),res=ex.res;
  const hasXY=!isNaN(ex.tx)&&!isNaN(ex.ty);
  const det=(ex.relT&&ex.alarmT&&ex.alarmT>=ex.relT)?fp((ex.alarmT-ex.relT)/1000,0)+' dtk':'-';
  const kv=[
    ['Label',ex.label],['Mulai',fmtD(ex.t0)],['Selesai',ex.end?fmtD(ex.end):'Sedang direkam'],['Durasi',durS((end-ex.t0)/1000)],
    ['Kecepatan angin',fp(ex.u,2)+' m/s'],['Sumber asli',hasXY?fp(ex.tx,2)+', '+fp(ex.ty,2)+' m':'Belum diisi'],
    ['Gas dilepas',ex.relT?fmtT(ex.relT):'Belum ditandai'],['Alarm pertama',ex.alarmT?fmtT(ex.alarmT)+' (node '+ex.alarmNodes+')':'Tidak ada'],
    ['Waktu deteksi',det],['Jumlah data',ex.rows.length+' baris']];
  let loc=null,note='';
  if(res){
    loc=[['Node tertinggi',res.hi],['Weighted centroid',res.ce],['Inversi GPM',res.gpm]].map(([n,p])=>{const e=errT(p,ex.tx,ex.ty);return[n,p?fp(p[0],2)+', '+fp(p[1],2)+' m':'-',e==null?'-':fp(e,1)+' %']});
    if(res.gpm)loc.push(['Laju emisi (Q)',fp(res.Q*1000,3)+' mg/s',''],['Confidence',fp(res.conf*100,1)+' %','']);
    note=res.why?'Inversi GPM tidak berjalan: '+res.why:'Inversi memakai '+res.n+' node aktif. Dengan 3 node, jumlah data sama dengan besaran yang dicari (x, y, Q), jadi hasil inversi kurang terkunci.';
  }
  const nodes=IDS.map(id=>{
    const s=ex.st[id]||{nrec:0,closed:0,first:null,last:null,restarts:0,ls:0,lc:0,peak:null,u:''};
    const e=s.closed+(s.first==null?0:s.last-s.first+1),pl=e?(e-s.nrec)/e*100:null;
    const c=cal[id]&&cal[id].r0;
    return['Node '+id,s.nrec,pl==null?'-':fp(pl,1)+' %',s.restarts,s.lc?fp(s.ls/s.lc,0)+' ms':'-',c?fp(c/1000,2)+' kOhm':'-',s.peak==null?'-':fp(s.peak,s.u==='ppm'?0:3)+' '+s.u];
  });
  return{kv,loc,note,nodes,
    nodeHead:['Node','Paket diterima','Packet loss','Restart','Latensi rata-rata','R0','Sinyal puncak']};
}
const tbl=(head,rows,cls='')=>`<table class="${cls}"><thead><tr>${head.map(h=>`<th>${esc(h)}</th>`).join('')}</tr></thead><tbody>${rows.map(r=>'<tr>'+r.map(c=>`<td>${esc(c)}</td>`).join('')+'</tr>').join('')}</tbody></table>`;
const kvTbl=kv=>'<table class="kv"><tbody>'+kv.map(([k,v])=>`<tr><th>${esc(k)}</th><td>${esc(v)}</td></tr>`).join('')+'</tbody></table>';
const msg=t=>{$('#xmsg').textContent=t};

function drawReport(){
  if($('#p-laporan').hidden)return;
  const ex=VIEW;
  $('#rdl').hidden=!ex;
  if(!ex){$('#rt').textContent='Laporan';$('#rep').innerHTML='<p class="note">Belum ada percobaan. Isi data di atas, lalu klik Mulai percobaan.</p>';return}
  const rp=report(ex),tot=ex.rows.length;
  $('#rt').textContent='Laporan: '+ex.label+(ex.end?' (selesai)':' (sedang direkam)');
  const last=ex.rows.slice(-40).reverse().map((r,j)=>rowCells(ex,r,tot-j));
  $('#rep').innerHTML=
    '<div class="scroll">'+kvTbl(rp.kv)+'</div>'+
    '<h3>Hasil lokalisasi</h3>'+(rp.loc?'<div class="scroll">'+tbl(['Metode','Posisi (x, y)','e_loc'],rp.loc)+'</div><p class="note">'+esc(rp.note)+'</p>':'<p class="note">Belum ada alarm, lokalisasi belum dijalankan.</p>')+
    '<h3>Kinerja jaringan per node</h3><div class="scroll">'+tbl(rp.nodeHead,rp.nodes)+'</div>'+
    '<h3>Data mentah</h3><div class="scroll">'+tbl(RAWHEAD,last)+'</div>'+
    '<p class="note">Menampilkan '+Math.min(40,tot)+' data terbaru dari '+tot+'. PDF dan CSV memuat semua data. Sinyal dalam ppm bila node terkalibrasi, indeks G bila belum.</p>';
}
function drawHist(){
  $('#hist').innerHTML=HIST.length?'<table><thead><tr><th>No</th><th>Label</th><th>Mulai</th><th>Durasi</th><th>Data</th><th>Alarm</th><th></th></tr></thead><tbody>'+
    HIST.map((ex,i)=>`<tr><td>${i+1}</td><td>${esc(ex.label)}</td><td>${fmtD(ex.t0)}</td><td>${durS((ex.end-ex.t0)/1000)}</td><td>${ex.rows.length}</td><td>${ex.alarmT?'Ya':'Tidak'}</td><td><div class="btns"><button class="btn line sm" data-a="lihat" data-i="${i}">Lihat</button><button class="btn line sm" data-a="pdf" data-i="${i}">PDF</button><button class="btn line sm" data-a="csv" data-i="${i}">CSV</button></div></td></tr>`).join('')+'</tbody></table>'
    :'<p class="note">Belum ada percobaan yang selesai.</p>';
}
function setExpUI(){
  $('#xs').disabled=!!EX;
  $('#xr').disabled=!EX||!!EX.relT;
  $('#xe').disabled=!EX;
  $('#lab').disabled=!!EX;
}
const fname=ex=>'MetaTrack_'+ex.label.replace(/[^\w-]+/g,'_')+'_'+fmtD(ex.t0).replace(' ','_').replace(/:/g,'-').slice(0,16);
function dl(name,blob){
  const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download=name;
  document.body.appendChild(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(a.href),1500);
}
function makeCSV(ex){
  const head='No,Waktu,t_detik,Node,Seq,Tegangan_V,Rs_ohm,Sinyal,Satuan,Status';
  const body=ex.rows.map((r,i)=>[i+1,fmtD(r.t),((r.t-ex.t0)/1000).toFixed(1),r.n,r.q,r.v,r.r==null?'':r.r.toFixed(1),r.s==null?'':r.s,r.s==null?'':(r.c?'ppm':'G'),r.k].join(','));
  dl(fname(ex)+'.csv',new Blob(['\ufeff'+head+'\n'+body.join('\n')],{type:'text/csv'}));
}
function makePDF(ex){
  if(!window.jspdf||!window.jspdf.jsPDF){msg('Library PDF gagal dimuat. Cek internet, lalu muat ulang halaman.');return}
  const doc=new window.jspdf.jsPDF({unit:'mm',format:'a4'});
  if(typeof doc.autoTable!=='function'){msg('Plugin tabel PDF gagal dimuat. Cek internet, lalu muat ulang halaman.');return}
  const rp=report(ex),M=15;let y=18;
  const opt={theme:'striped',margin:{left:M,right:M},styles:{fontSize:9,cellPadding:1.6,textColor:[26,36,48]},
    headStyles:{fillColor:[234,242,251],textColor:[11,90,166],fontStyle:'bold'},alternateRowStyles:{fillColor:[247,248,250]}};
  const title=t=>{if(y>262){doc.addPage();y=18}doc.setFont('helvetica','bold');doc.setFontSize(11);doc.setTextColor(26,36,48);doc.text(t,M,y);y+=3};
  const after=()=>{y=doc.lastAutoTable.finalY+9};
  doc.setFont('helvetica','bold');doc.setFontSize(16);doc.text('Laporan Percobaan MetaTrack',M,y);y+=7;
  doc.setFont('helvetica','normal');doc.setFontSize(10);doc.setTextColor(107,119,133);doc.text(ex.label+'   |   '+fmtD(ex.t0),M,y);y+=9;

  title('Ringkasan');
  doc.autoTable({...opt,startY:y,body:rp.kv,columnStyles:{0:{cellWidth:45,fontStyle:'bold'}}});after();

  title('Hasil lokalisasi');
  if(rp.loc){doc.autoTable({...opt,startY:y,head:[['Metode','Posisi (x, y)','e_loc']],body:rp.loc});y=doc.lastAutoTable.finalY+4;
    doc.setFont('helvetica','normal');doc.setFontSize(8);doc.setTextColor(107,119,133);
    const ln=doc.splitTextToSize(rp.note,180);doc.text(ln,M,y);y+=ln.length*4+6}
  else{doc.setFont('helvetica','normal');doc.setFontSize(9);doc.setTextColor(107,119,133);doc.text('Tidak ada alarm, lokalisasi tidak dijalankan.',M,y+3);y+=12}

  title('Kinerja jaringan per node');
  doc.autoTable({...opt,startY:y,head:[rp.nodeHead],body:rp.nodes});after();

  if(ex.imgMap){
    if(y>190){doc.addPage();y=18}
    title('Peta lokasi sumber (saat alarm terakhir)');
    doc.addImage(ex.imgMap,'PNG',M,y,180,72);y+=76;
    doc.setFont('helvetica','normal');doc.setFontSize(8);doc.setTextColor(107,119,133);
    doc.text('Kotak: node tertinggi. Segitiga: weighted centroid. Belah ketupat: inversi GPM. X: sumber sebenarnya. Area merah: peluang sumber.',M,y);y+=9;
  }
  if(ex.imgChart){
    if(y>225){doc.addPage();y=18}
    title('Sinyal tiap node, 5 menit terakhir sebelum percobaan selesai');
    doc.addImage(ex.imgChart,'PNG',M,y,180,42.5);y+=46;
    doc.setFont('helvetica','normal');doc.setFontSize(8);doc.setTextColor(107,119,133);
    doc.text('Node 1 biru, Node 2 hijau, Node 3 oranye. Satuan ppm bila terkalibrasi, indeks G bila belum.',M,y);y+=9;
  }

  doc.addPage();y=18;
  title('Data mentah ('+ex.rows.length+' baris)');
  doc.autoTable({...opt,startY:y,styles:{...opt.styles,fontSize:8,cellPadding:1.2},head:[RAWHEAD],body:ex.rows.map((r,i)=>rowCells(ex,r,i+1))});

  const n=doc.getNumberOfPages();
  for(let i=1;i<=n;i++){doc.setPage(i);doc.setFont('helvetica','normal');doc.setFontSize(8);doc.setTextColor(120);
    doc.text('MetaTrack - '+ex.label,M,291);doc.text('Halaman '+i+' dari '+n,195,291,{align:'right'})}
  doc.save(fname(ex)+'.pdf');
  msg('PDF terunduh: '+fname(ex)+'.pdf');
}

$('#xs').onclick=()=>{
  if(EX)return;
  if(!cl||!cl.connected){msg('Hubungkan ke broker dulu (tombol Hubungkan di kanan atas).');return}
  const no=HIST.length+1;
  EX={no,label:$('#lab').value.trim()||('Percobaan '+no),t0:Date.now(),u:num('u'),tx:parseFloat($('#tx').value),ty:parseFloat($('#ty').value),
    rows:[],st:{},relT:null,alarmT:null,alarmNodes:'',res:null,imgMap:null,imgChart:null,end:null,cal:null};
  VIEW=EX;setExpUI();
  log('Percobaan dimulai: '+EX.label+'.');
  msg('Percobaan berjalan. Klik Tandai gas dilepas saat valve dibuka.');
  tick();
};
$('#xr').onclick=()=>{
  if(!EX||EX.relT)return;
  if(IDS.some(id=>st[id].r0==null)){msg('Baseline belum selesai di semua node. Tunggu dulu sebelum menandai gas dilepas.');return}
  EX.relT=Date.now();setExpUI();log('Gas dilepas ditandai pada '+fmtT(EX.relT));
  msg('Gas dilepas ditandai pukul '+fmtT(EX.relT)+'. Klik Selesai dan unduh PDF setelah data cukup.');
};
$('#xe').onclick=()=>{
  if(!EX)return;
  EX.end=Date.now();EX.cal=liveCal();
  drawChart(Object.values(st));EX.imgChart=$('#chart').toDataURL('image/png');
  const done=EX;HIST.push(done);EX=null;VIEW=done;
  setExpUI();drawHist();log('Percobaan selesai: '+done.label+' ('+done.rows.length+' data)');
  makePDF(done);tick();
};
$('#rpdf').onclick=()=>{if(VIEW)makePDF(VIEW)};
$('#rcsv').onclick=()=>{if(VIEW)makeCSV(VIEW)};
$('#hist').onclick=e=>{
  const b=e.target.closest('button');if(!b)return;
  const ex=HIST[+b.dataset.i];if(!ex)return;
  if(b.dataset.a==='lihat'){VIEW=ex;drawReport()}
  else if(b.dataset.a==='pdf')makePDF(ex);
  else makeCSV(ex);
};
addEventListener('beforeunload',e=>{if(EX){e.preventDefault();e.returnValue=''}});

// ---------- MQTT ----------
let cl=null;
const log=m=>{const e=$('#log');e.textContent+=`[${new Date().toLocaleTimeString('id-ID')}] ${m}\n`;e.scrollTop=e.scrollHeight};
function setConn(ok,t){$('#cd').className='dot '+(ok?'on':'off');$('#ct').textContent=t;$('#bc').textContent=ok?'Putuskan':'Hubungkan'}
function connect(){
  if(cl){cl.end(true);cl=null;setConn(false,'Terputus');return}
  if(typeof mqtt==='undefined'){setConn(false,'Library MQTT gagal dimuat (cek internet)');return}
  const p=cfg.prefix;setConn(false,'Menghubungkan…');
  const o={clientId:'metatrack-dash-'+Math.random().toString(16).slice(2,8),reconnectPeriod:3000,connectTimeout:8000};
  if(cfg.user){o.username=cfg.user;o.password=cfg.pass}
  cl=mqtt.connect(cfg.host,o);
  cl.on('connect',()=>{setConn(true,'Terhubung');cl.subscribe([p+'/+/data',p+'/+/ack',p+'/+/status']);tick()});
  cl.on('reconnect',()=>setConn(false,'Menghubungkan ulang…'));
  cl.on('close',()=>{if(cl)setConn(false,'Terputus')});
  cl.on('error',e=>log('MQTT error: '+e.message));
  cl.on('message',(t,m)=>{
    const q=t.split('/'),id=q[q.length-2],kind=q[q.length-1],txt=m.toString();
    if(!IDS.includes(id))return;
    if(kind==='data'){try{onData(JSON.parse(txt))}catch(e){log('Paket tidak valid dari node '+id)}sched()}
    else if(kind==='status'){getNode(id).status=txt;log('Node '+id+' '+txt)}
    else if(kind==='ack'){const n=getNode(id),v=txt.match(/fw (\S+)/);if(v)n.fw=v[1];log('Node '+id+': '+txt)}
  });
}
function send(c){
  if(!cl||!cl.connected){log('Belum terhubung ke broker');return}
  const t=$('#tg').value;cl.publish(`${cfg.prefix}/${t}/cmd`,c);log(`Kirim ke ${t}: ${c.startsWith('ota=')?'ota=***':c}`);
}
$('#bc').onclick=connect;
document.querySelectorAll('[data-c]').forEach(b=>b.onclick=()=>send(b.dataset.c));
$('#bo').onclick=()=>{
  const k=$('#ok').value,u=$('#ou').value.trim();
  if(!k||!u.startsWith('http://')){log('OTA dibatalkan: isi kunci dan URL yang diawali http://');return}
  if(confirm('Kirim OTA ke node '+$('#tg').value+'?'))send(`ota=${k};${u}`);
};
$('#bb').onclick=()=>{rebase();log('Baseline direkam ulang');tick()};

// ---------- navigasi halaman ----------
const TTL={pantau:'Pantau',laporan:'Laporan percobaan',kontrol:'Kontrol',setelan:'Pengaturan'};
function show(p){
  document.querySelectorAll('.page').forEach(s=>s.hidden=s.id!=='p-'+p);
  document.querySelectorAll('nav button').forEach(b=>b.classList.toggle('act',b.dataset.p===p));
  $('#ttl').textContent=TTL[p];tick();
}
document.querySelectorAll('nav button').forEach(b=>b.onclick=()=>show(b.dataset.p));
setInterval(tick,1000);
addEventListener('resize',tick);
setExpUI();drawHist();
show('pantau');