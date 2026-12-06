// DynamicWindow 폰 전송: 6자리 코드 -> 공개 WebTorrent 트래커로 서로 찾기 -> WebRTC 직접 연결 -> 파일 전송.
// 파일은 서버를 거치지 않는다(트래커는 연결 정보만 전달). 코드는 3분 뒤, 또는 상대가 붙으면 즉시 만료된다.
export const TRACKERS = ['wss://tracker.openwebtorrent.com', 'wss://tracker.webtorrent.dev'];   // shortcut: 공개 트래커는 죽을 수 있다, 앱 설정에서 바꿀 수 있게 열어 둘 것
export const ICE = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] }];
export const CODE_TTL_MS = 3 * 60 * 1000;
const CHUNK = 16 * 1024, HIGH = 1 << 20;

/** SDP의 연결 후보를 종류별로 센다(진단용): host(같은 망 주소, .local이면 이름으로 가린 것), srflx(공인 주소), relay(중계). */
export function candSummary(sdp) {
  const c = { host: 0, srflx: 0, relay: 0, prflx: 0, mdns: 0 }, kinds = [];
  const kind = a => a.endsWith('.local') ? '이름' : a.includes(':') ? 'v6' : /^100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\./.test(a) ? 'TS' : /^(10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)/.test(a) ? '사설' : '공인';
  for (const l of sdp.split(String.fromCharCode(10))) if (l.startsWith('a=candidate')) { const p = l.trim().split(' '); const t = p[p.indexOf('typ') + 1]; c[t] = (c[t] || 0) + 1; if (p[4]?.endsWith('.local')) c.mdns++; kinds.push(t[0] + ':' + p[2][0] + ':' + kind(p[4])); }
  return `host ${c.host}(이름 ${c.mdns}) srflx ${c.srflx} relay ${c.relay} [${kinds.join(' ')}]`;
}
const rid = () => [...crypto.getRandomValues(new Uint8Array(10))].map(b => b.toString(16).padStart(2, '0')).join('');   // 20자
export function newCode() {                       // 한쪽으로 치우치지 않게 거절 표본 추출
  const a = new Uint32Array(1), lim = 4294000000;
  do crypto.getRandomValues(a); while (a[0] >= lim);
  return String(a[0] % 1000000).padStart(6, '0');
}
async function infoHash(code) {
  const d = await crypto.subtle.digest('SHA-1', new TextEncoder().encode('dynamicwindow:v1:' + code));
  return String.fromCharCode(...new Uint8Array(d));
}
const waitIce = pc => new Promise(r => {
  if (pc.iceGatheringState === 'complete') return r();
  const f = () => pc.iceGatheringState === 'complete' && (pc.removeEventListener('icegatheringstatechange', f), r());
  pc.addEventListener('icegatheringstatechange', f); setTimeout(r, 4000);
});

/** 같은 코드의 방에서 상대를 찾는다. host=true면 코드를 만든 쪽(PC), 아니면 코드를 입력한 쪽(폰). */
export class Link extends EventTarget {
  constructor(code, host) { super(); this.code = code; this.host = host; this.id = rid(); this.socks = []; this.done = false; this.pc = null; this.ch = null; this.rx = null; }
  emit(t, d) { this.dispatchEvent(new CustomEvent(t, { detail: d })); }
  async start() {
    this.hash = await infoHash(this.code);
    this.timer = setTimeout(() => this.expire('만료됨'), CODE_TTL_MS);
    for (const u of TRACKERS) this.open(u);
    this.keep = setInterval(() => this.refresh(), 20000);          // 트래커가 연결을 끊거나 등록을 잊어도 다시 알린다
    if (!this.host) setTimeout(() => { if (!this.answered && !this.done) this.emit('hint', { open: this.socks.filter(s => s.readyState === 1).length, total: TRACKERS.length }); }, 15000);
    if (!this.host) await this.makeOffer();
  }
  open(u) {
    let w; try { w = new WebSocket(u); } catch { return; }
    this.socks.push(w);
    w.__u = u;
    w.onerror = w.onclose = () => { if (!this.done) this.emit('status', { open: this.socks.filter(s => s.readyState === 1).length, total: TRACKERS.length }); };
    w.onopen = () => { this.emit('status', { open: this.socks.filter(s => s.readyState === 1).length, total: TRACKERS.length }); if (this.host) this.send(w, { numwant: 0 }); else if (this.offer) this.send(w, this.offer); };
    w.onmessage = e => { try { const m = JSON.parse(e.data); (this.log ??= []).push(Object.keys(m).join(',') + (m.failure_reason ? ' FAIL:' + m.failure_reason : '')); this.onTracker(w, m).catch(x => this.log.push('ERR ' + x)); } catch { } };
  }
  send(w, extra) { if (w.readyState === 1) w.send(JSON.stringify({ action: 'announce', info_hash: this.hash, peer_id: this.id, uploaded: 0, downloaded: 0, left: this.host ? 0 : 1, event: 'started', ...extra })); }
  async makeOffer() {
    this.pc = new RTCPeerConnection({ iceServers: ICE });
    this.pc.onconnectionstatechange = () => this.connChanged(this.pc);
    this.ch = this.pc.createDataChannel('dw'); this.wire(this.ch);
    await this.pc.setLocalDescription(await this.pc.createOffer()); await waitIce(this.pc);
    this.oid = rid();
    this.offer = { numwant: 5, offers: [{ offer_id: this.oid, offer: { type: 'offer', sdp: this.pc.localDescription.sdp } }] };
    this.socks.forEach(w => this.send(w, this.offer));
  }
  async onTracker(w, m) {
    if (this.done || m.info_hash !== this.hash || m.peer_id === this.id) return;
    if (this.host && m.offer && !this.pending) { this.pending = { m, w }; this.emit('peer'); this.answer(); }       // 첫 번째로 온 상대만 받는다. 답은 바로 보낸다(허용을 기다리다 늦으면 사파리가 연결을 못 맺는다). 파일은 허용 뒤에만 보낸다
    else if (this.host && m.offer && this.answerMsg && m.offer_id === this.pending?.m.offer_id) w.send(JSON.stringify(this.answerMsg));          // 폰이 화면이 꺼졌다 켜지며 같은 요청을 다시 보냈다: 놓쳤을 답을 다시 보낸다
    else if (!this.host && m.answer && m.offer_id === this.oid && !this.answered) {
      this.answered = true; await this.pc.setRemoteDescription(m.answer); this.closeTrackers();
    }
  }
  approve() { this.approved = true; this.emit('approved'); }       // 사용자가 허용했다: 이제부터 파일을 보내도 된다(보내는 쪽 앱이 이 표시를 보고 시작한다)
  async answer() {
    const { m, w } = this.pending; if (this.pc || this.done) return;
    const pc = this.pc = new RTCPeerConnection({ iceServers: ICE });
    pc.onconnectionstatechange = () => this.connChanged(pc);
    pc.ondatachannel = e => { this.ch = e.channel; this.wire(this.ch); };
    await pc.setRemoteDescription(m.offer); await pc.setLocalDescription(await pc.createAnswer()); await waitIce(pc);
    // 답에는 등록 정보(event, left 등)를 붙이지 않는다: 붙이면 tracker.openwebtorrent.com이 상대에게 전달하지 않는다(시험으로 확인)
    this.answerMsg = { action: 'announce', info_hash: this.hash, peer_id: this.id, numwant: 0, to_peer_id: m.peer_id, offer_id: m.offer_id, answer: { type: 'answer', sdp: pc.localDescription.sdp } };
    w.send(JSON.stringify(this.answerMsg));
    // 트래커 연결은 연결이 맺어질 때(채널이 열릴 때)까지 둔다: 폰이 놓친 답을 다시 보내야 할 수 있다. 첫 요청만 받으므로 코드는 이미 사용된 것이다.
  }
  deny() { this.pending = null; }                                 // 거절하면 다음 상대를 기다린다
  /** 연결 상태가 바뀌면 알린다. 연결 중이 10초를 넘기면 브라우저가 실패를 선언하기를 기다리지 않고 진단 정보를 먼저 보낸다. */
  connChanged(pc) {
    if (pc.connectionState === 'failed' || pc.connectionState === 'connected') this.stats().then(s => this.emit('ice', this.iceInfo() + ' | ' + s));
    this.emit('conn', pc.connectionState);
    if (pc.connectionState === 'connecting') setTimeout(async () => { if (pc.connectionState === 'connecting') { this.emit('ice', this.iceInfo() + ' | ' + await this.stats()); this.emit('conn', 'slow'); } }, 10000);
  }
  /** 연결 확인 신호(STUN)가 실제로 오갔는지: 보냄=내가 보낸 수, 받음=상대가 보낸 것을 받은 수, 응답=내 신호에 온 응답 수. 받음>0이면 상대→나 길이, 응답>0이면 나→상대 길이가 열려 있다. */
  async stats() {
    try {
      const n = {}; let s = 0, r = 0, a = 0, tot = 0;
      (await this.pc.getStats()).forEach(x => { if (x.type === 'candidate-pair') { tot++; n[x.state] = (n[x.state] || 0) + 1; s += x.requestsSent || 0; r += x.requestsReceived || 0; a += x.responsesReceived || 0; } });
      return `쌍 ${tot} ${JSON.stringify(n)} 보냄 ${s} 받음 ${r} 응답 ${a}`;
    } catch (e) { return '통계 없음'; }
  }
  iceInfo() { const pc = this.pc; return `나: ${candSummary(pc?.localDescription?.sdp || '')} / 상대: ${candSummary(pc?.remoteDescription?.sdp || '')}`; }
  refresh() {
    if (this.done) return;
    for (const u of TRACKERS) {
      const w = this.socks.find(s => s.__u === u);
      if (!w || w.readyState > 1) { this.socks = this.socks.filter(s => s !== w); this.open(u); }
      else if (w.readyState === 1) this.host ? this.send(w, { numwant: 0 }) : (this.offer && !this.answered && this.send(w, this.offer));
    }
  }
  closeTrackers() { clearInterval(this.keep); clearTimeout(this.timer); this.socks.forEach(w => { try { w.close(); } catch { } }); this.socks = []; }
  expire(why) { if (this.done) return; this.done = true; this.closeTrackers(); try { this.pc?.close(); } catch { } this.emit('closed', why); }
  cancel() { this.expire('취소됨'); }
  wire(ch) {
    ch.binaryType = 'arraybuffer'; ch.bufferedAmountLowThreshold = HIGH / 2;
    ch.onopen = () => { this.closeTrackers(); this.emit('open'); };          // 연결되면 코드는 즉시 만료(트래커 연결을 닫는다)
    ch.onclose = () => this.emit('closed', '연결이 끊어졌습니다');          // 끊기면 같은 코드로 다시 붙지 못한다(새 코드가 필요)
    ch.onmessage = e => this.onData(e.data);
  }
  /** next()가 다음 조각(ArrayBuffer)을 주고, 끝나면 null을 준다. 채널이 밀리면 기다린다. */
  async sendStream(meta, next) {
    const ch = this.ch; ch.send(JSON.stringify({ t: 'meta', ...meta })); let sent = 0;
    let nxt = next();          // 보내는 동안 다음 조각을 미리 요청해 둔다(왕복 대기를 숨긴다)
    for (let c; (c = await nxt); ) {
      nxt = next();
      for (let o = 0; o < c.byteLength; o += CHUNK) {
        if (ch.bufferedAmount > HIGH) await new Promise(r => ch.addEventListener('bufferedamountlow', r, { once: true }));
        ch.send(c.slice(o, o + CHUNK));
      }
      sent += c.byteLength; this.emit('progress', { sent, size: meta.size });
    }
    ch.send(JSON.stringify({ t: 'end' }));
    await new Promise(r => { this._ack = r; setTimeout(r, 30000); });          // 받는 쪽이 "다 받았다"고 확인해 줄 때까지 기다린다(그 전에 닫으면 마지막 조각이 잘린다)
  }
  sendFile(file) { let o = 0; return this.sendStream({ name: file.name, size: file.size, type: file.type }, async () => { if (o >= file.size) return null; const c = await file.slice(o, o + 65536).arrayBuffer(); o += 65536; return c; }); }
  onData(d) {
    if (typeof d === 'string') {
      const m = JSON.parse(d);
      if (m.t === 'meta') this.rx = { ...m, got: 0, parts: [] };
      else if (m.t === 'end' && this.rx) { const f = this.rx; this.rx = null; this.ch.send(JSON.stringify({ t: 'ack' })); this.emit('file', { name: f.name, blob: new Blob(f.parts, { type: f.type }), ok: f.got === f.size }); }
      else if (m.t === 'ack') this._ack?.();
    } else if (this.rx) { this.rx.parts.push(d); this.rx.got += d.byteLength; this.emit('progress', { got: this.rx.got, size: this.rx.size }); }
  }
}
