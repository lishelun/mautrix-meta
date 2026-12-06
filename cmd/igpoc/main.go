package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/cookies"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
)

type ChatMsg struct {
	ID   string `json:"id"`
	Out  bool   `json:"out"`
	Text string `json:"text"`
	Date int64  `json:"date"`
}

type Thread struct {
	ID       string `json:"id"`
	Title    string `json:"title"`
	Kind     string `json:"kind"`
	Last     string `json:"last"`
	LastAt   int64  `json:"lastAt"`
	Username string `json:"username"`
}

type App struct {
	mu       sync.RWMutex
	client   *instameow.Client
	ownID    int64
	stage    string
	errMsg   string
	threads  []Thread
	rawMap   map[string]*slidetypes.ThreadInfo
	curID    string
	curThreadFBID string
	curTitle string
	messages []ChatMsg
	msgSeq   int64
	started  int64
}

func main() {
	sessionID := strings.TrimRight(strings.TrimSpace(os.Getenv("IG_SESSIONID")), ";")
	if sessionID == "" {
		fmt.Println("缺少 IG_SESSIONID")
		fmt.Println()
		fmt.Println("  IG_PROXY=http://127.0.0.1:10808 \\")
		fmt.Println("  IG_SESSIONID='123456789%3Aabc...' ./igweb")
		os.Exit(1)
	}

	app := &App{stage: "starting", rawMap: map[string]*slidetypes.ThreadInfo{}, started: time.Now().Unix()}
	go app.bootstrap(sessionID)

	mux := http.NewServeMux()
	mux.HandleFunc("/", app.index)
	mux.HandleFunc("/api/state", app.state)
	mux.HandleFunc("/api/open", app.openChat)
	mux.HandleFunc("/api/send", app.sendHandler)
	mux.HandleFunc("/api/refresh", app.refreshHandler)

	addr := "127.0.0.1:8899"
	fmt.Printf("打开 http://%s\n", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		fmt.Println("服务退出:", err)
	}
}

func (a *App) bootstrap(sessionID string) {
	logger := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05"}).
		With().Timestamp().Logger().Level(zerolog.InfoLevel)

	c := &cookies.Cookies{Platform: types.Instagram}
	values := map[cookies.MetaCookieName]string{cookies.IGCookieSessionID: sessionID}
	if uid := userIDFromSession(sessionID); uid != "" {
		values[cookies.IGCookieDSUserID] = uid
		logger.Info().Str("ds_user_id", uid).Msg("从 sessionid 推导出用户 ID")
	}
	if v := os.Getenv("IG_CSRFTOKEN"); v != "" {
		values[cookies.IGCookieCSRFToken] = v
	}
	c.UpdateValues(values)

	client := instameow.NewClient(instameow.ClientParams{Cookies: c, Log: logger})

	if proxy := os.Getenv("IG_PROXY"); proxy != "" {
		if err := client.GetHTTP().SetProxy(proxy); err != nil {
			a.setErr("设置代理失败: " + err.Error())
			return
		}
		logger.Info().Str("proxy", proxy).Msg("已启用代理")
	}

	client.SetEventHandler(func(ctx context.Context, evt slidetypes.ClientEvent) error {
		switch e := evt.(type) {
		case *slidetypes.Connected:
			fmt.Println("[WS] 已连接")
		case *slidetypes.Disconnected:
			fmt.Printf("[WS] 断开 failure=%d err=%v\n", e.FailureCount, e.Error)
		case *slidetypes.AuthError:
			fmt.Println("[WS] 认证错误:", e.Error)
		case *slidetypes.Delta:
			if d, ok := e.Data.(*slidetypes.NewMessageEvent); ok && d.Message != nil {
				a.onIncoming(e.ThreadIGID, d.Message)
			}
		}
		return nil
	})

	a.mu.Lock()
	a.client = client
	a.mu.Unlock()

	ctx := context.Background()
	if _, _, err := client.LoadIndex(ctx); err != nil {
		raw := err.Error()
		switch {
		case strings.Contains(raw, "account suspended"):
			a.setErr("账号已被 Instagram 封禁（suspended）。请在浏览器登录查看申诉入口，或换一个正常使用的账号。新注册的号接入 API 几乎必然被封。")
		case strings.Contains(raw, "challenge_required"):
			a.setErr("账号需要验证：请先在浏览器登录并通过验证（短信/邮箱），再重新复制 sessionid。")
		case strings.Contains(raw, "login_required") || strings.Contains(raw, "not logged in"):
			a.setErr("sessionid 已失效：请重新登录 instagram.com，复制新的 sessionid。")
		default:
			a.setErr("加载失败：" + truncate(raw, 200))
		}
		return
	}
	if !client.IsAuthenticated() {
		a.setErr("sessionid 无效或账号被限制")
		return
	}

	a.mu.Lock()
	a.ownID = client.GetOwnFBID()
	a.mu.Unlock()

	a.loadThreads(ctx)

	// 长连接：用于实时收取新消息
	go func() {
		logger.Info().Msg("建立 WebSocket 长连接…")
		client.Connect(ctx)
		logger.Warn().Msg("WebSocket 断开")
	}()

	a.mu.Lock()
	a.stage = "ready"
	a.mu.Unlock()
	logger.Info().Int64("own_id", client.GetOwnFBID()).Msg("就绪")
}

func (a *App) setErr(msg string) {
	a.mu.Lock()
	a.stage = "error"
	a.errMsg = msg
	a.mu.Unlock()
	fmt.Println("❌", msg)
}

func (a *App) loadThreads(ctx context.Context) {
	a.mu.RLock()
	client := a.client
	a.mu.RUnlock()
	if client == nil {
		return
	}

	_, mailbox, err := client.LoadIndex(ctx)
	if err != nil || mailbox == nil {
		return
	}

	var list []Thread
	raw := map[string]*slidetypes.ThreadInfo{}
	for _, edge := range mailbox.ThreadsByFolder.Edges {
		t := edge.Node.AsIGDirectThread
		if t == nil {
			continue
		}
		kind := "私聊"
		if t.IsGroup {
			kind = "群聊"
		}
		last := ""
		if t.SlideMessages != nil {
			for _, me := range t.SlideMessages.Edges {
				if me.Node != nil {
					last = messageText(me.Node)
				}
			}
		}
		username := ""
		for _, u := range t.Users {
			if u != nil && u.Username != "" {
				username = u.Username
				break
			}
		}
		list = append(list, Thread{
			ID: t.ID, Title: titleOf(t), Kind: kind, Last: truncate(last, 60),
			LastAt: t.LastActivityTimestampMS.UnixMilli(), Username: username,
		})
		raw[t.ID] = t
	}
	sort.SliceStable(list, func(i, j int) bool { return list[i].LastAt > list[j].LastAt })

	a.mu.Lock()
	a.threads = list
	a.rawMap = raw
	a.mu.Unlock()
}

// onIncoming 处理 WebSocket 推送的新消息
func (a *App) onIncoming(threadIGID string, m *slidetypes.Message) {
	text := messageText(m)
	if text == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	sameThread := a.curID != "" &&
		(threadIGID == a.curThreadFBID || threadIGID == a.curID || m.ThreadFBID == a.curThreadFBID)
	if sameThread {
		a.messages = append(a.messages, ChatMsg{
			ID:   m.MessageID,
			Out:  m.SenderFBID == a.ownID,
			Text: text,
			Date: m.TimestampMS.UnixMilli() / 1000,
		})
		a.msgSeq++
	}
	fmt.Printf("[WS] 新消息 thread=%s from=%d %q\n", threadIGID, m.SenderFBID, truncate(text, 40))
}

func (a *App) index(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Write([]byte(pageHTML))
}

func (a *App) state(w http.ResponseWriter, r *http.Request) {
	a.mu.RLock()
	resp := map[string]any{
		"stage": a.stage, "error": a.errMsg, "ownId": a.ownID,
		"threads": a.threads, "curId": a.curID, "curTitle": a.curTitle,
		"messages": a.messages, "msgSeq": a.msgSeq,
	}
	a.mu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (a *App) openChat(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}

	a.mu.RLock()
	t := a.rawMap[req.ID]
	own := a.ownID
	a.mu.RUnlock()
	if t == nil {
		writeErr(w, "找不到该会话，点「刷新」重试")
		return
	}

	var msgs []ChatMsg
	if t.SlideMessages != nil {
		for _, e := range t.SlideMessages.Edges {
			if e.Node == nil {
				continue
			}
			m := e.Node
			msgs = append(msgs, ChatMsg{
				ID:   m.MessageID,
				Out:  m.SenderFBID == own,
				Text: messageText(m),
				Date: m.TimestampMS.UnixMilli() / 1000,
			})
		}
		sort.SliceStable(msgs, func(i, j int) bool { return msgs[i].Date < msgs[j].Date })
	}

	a.mu.Lock()
	a.curID = req.ID
	a.curThreadFBID = t.ThreadFBID
	a.curTitle = titleOf(t)
	a.messages = msgs
	a.msgSeq++
	a.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "title": a.curTitle, "count": len(msgs)})
}

func (a *App) sendHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID   string `json:"id"`
		Text string `json:"text"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		writeErr(w, "消息不能为空")
		return
	}
	if req.ID == "" {
		req.ID = a.curID
	}

	a.mu.RLock()
	client := a.client
	t := a.rawMap[req.ID]
	own := a.ownID
	a.mu.RUnlock()
	if client == nil || t == nil {
		writeErr(w, "尚未就绪或会话不存在")
		return
	}

	var recipients []string
	ownStr := strconv.FormatInt(own, 10)
	for _, u := range t.Users {
		if u == nil || u.ID == "" || u.ID == ownStr {
			continue
		}
		recipients = append(recipients, u.ID)
	}
	if len(recipients) == 0 {
		writeErr(w, "无法确定接收者（会话成员为空）")
		return
	}

	threadID := t.ID
	sendReq := &slidetypes.SendTextRequest{
		IGThreadIGID:       &threadID,
		RecipientIGIDs:     recipients,
		OfflineThreadingID: otid(),
		Text:               slidetypes.SensitiveString{Value: req.Text},
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	if _, err := client.SendMessage(ctx, sendReq); err != nil {
		writeErr(w, "发送失败: "+err.Error())
		return
	}

	a.mu.Lock()
	a.messages = append(a.messages, ChatMsg{
		ID: otid(), Out: true, Text: req.Text, Date: time.Now().Unix(),
	})
	a.msgSeq++
	a.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

func (a *App) refreshHandler(w http.ResponseWriter, r *http.Request) {
	go a.loadThreads(context.Background())
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

func writeErr(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(400)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func messageText(m *slidetypes.Message) string {
	if m == nil {
		return ""
	}
	if txt, ok := m.Content.Content.(*slidetypes.MessageContentText); ok {
		return txt.TextBody
	}
	switch m.Content.TypeName {
	case "SlideMessageImage", "SlideMessageImage2":
		return "[图片]"
	case "SlideMessageVoice", "SlideMessageAudio":
		return "[语音]"
	case "SlideMessageVideo":
		return "[视频]"
	case "SlideMessageSticker":
		return "[贴纸]"
	}
	if m.ContentType != "" && m.ContentType != "text" {
		return "[" + m.ContentType + "]"
	}
	return ""
}

func titleOf(t *slidetypes.ThreadInfo) string {
	if t.ThreadTitle != "" {
		return t.ThreadTitle
	}
	var names []string
	for _, u := range t.Users {
		if u == nil {
			continue
		}
		if u.Username != "" {
			names = append(names, "@"+u.Username)
		} else if u.FullName != "" {
			names = append(names, u.FullName)
		}
	}
	if len(names) > 0 {
		return strings.Join(names, ", ")
	}
	return "(无标题)"
}

func userIDFromSession(s string) string {
	decoded, err := url.QueryUnescape(s)
	if err != nil {
		decoded = s
	}
	if i := strings.Index(decoded, ":"); i > 0 {
		head := decoded[:i]
		if _, err := strconv.ParseInt(head, 10, 64); err == nil {
			return head
		}
	}
	return ""
}

func otid() string {
	ms := time.Now().UnixMilli()
	return fmt.Sprintf("%d%03d", ms, time.Now().UnixNano()%1000)
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

const pageHTML = `<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Instagram 对话</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font:15px/1.55 -apple-system,"PingFang SC",sans-serif;background:#fafafa;color:#111;
height:100vh;display:flex;align-items:center;justify-content:center;padding:16px}
.app{background:#fff;border-radius:14px;width:100%;max-width:900px;height:min(90vh,820px);
display:flex;overflow:hidden;box-shadow:0 8px 28px rgba(0,0,0,.08);border:1px solid #eee}
.side{width:300px;border-right:1px solid #f0f0f0;display:flex;flex-direction:column;background:#fff}
.side-head{padding:14px 16px;border-bottom:1px solid #f2f4f6;display:flex;align-items:center;gap:8px}
.side-head h1{font-size:15px;font-weight:600;flex:1}
.side-head button{border:none;background:none;color:#0095f6;font-size:13px;cursor:pointer}
.list{flex:1;overflow-y:auto}
.item{padding:10px 14px;border-bottom:1px solid #f7f7f7;cursor:pointer}
.item:hover{background:#fafafa}
.item.on{background:#eef6ff}
.item .t{font-size:14px;font-weight:500;margin-bottom:2px}
.item .s{font-size:12px;color:#8e8e8e;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.item .k{font-size:11px;color:#b0b0b0;margin-left:6px}
.main{flex:1;display:flex;flex-direction:column;min-width:0}
.head{padding:14px 16px;border-bottom:1px solid #f2f4f6;display:flex;align-items:center;gap:10px}
.head h2{font-size:15px;font-weight:600;flex:1}
.dot{width:8px;height:8px;border-radius:50%;background:#3ec98a}
.dot.warn{background:#e8b33c}
.dot.bad{background:#f0616d}
.msgs{flex:1;overflow-y:auto;padding:16px 14px;background:#fafafa;display:flex;flex-direction:column;gap:8px}
.bubble{max-width:72%;padding:8px 12px;border-radius:16px;font-size:14px;word-break:break-word;white-space:pre-wrap}
.bubble.in{background:#fff;border:1px solid #ececec;align-self:flex-start;border-bottom-left-radius:4px}
.bubble.out{background:#0095f6;color:#fff;align-self:flex-end;border-bottom-right-radius:4px}
.time{font-size:10.5px;opacity:.55;margin-top:3px}
.empty{color:#9aa4ae;font-size:13px;text-align:center;margin:auto;padding:20px}
.compose{display:flex;gap:8px;padding:10px 12px;border-top:1px solid #f0f0f0}
.compose input{flex:1;padding:10px 14px;border:1px solid #e5e5e5;border-radius:20px;font-size:14px}
.compose button{padding:0 20px;border:none;border-radius:20px;background:#0095f6;color:#fff;font-size:14px;cursor:pointer}
.compose button:disabled{background:#b9d3e8}
.err{color:#ed4956;font-size:13px;padding:16px;text-align:center}
.errbox{margin:auto;max-width:460px;padding:24px;text-align:center}
.errbox .ico{font-size:32px;margin-bottom:12px}
.errbox .ttl{font-size:15px;font-weight:600;color:#ed4956;margin-bottom:10px}
.errbox .msg{font-size:13px;line-height:1.7;color:#666;text-align:left;background:#fff5f5;
border:1px solid #ffe0e0;border-radius:10px;padding:14px 16px}
.center{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:center;padding:24px;gap:12px}
.hidden{display:none!important}
</style></head><body>
<div class="app">
  <div class="side">
    <div class="side-head">
      <h1>Instagram</h1>
      <button onclick="refresh()">刷新</button>
    </div>
    <div id="list" class="list"></div>
  </div>
  <div class="main">
    <div class="head">
      <div id="dot" class="dot warn"></div>
      <h2 id="title">选择左侧会话</h2>
    </div>
    <div id="msgs" class="msgs"><div class="empty">尚未选择对话</div></div>
    <div class="compose">
      <input id="text" placeholder="输入消息…" onkeydown="if(event.key==='Enter')send()">
      <button id="sendBtn" onclick="send()">发送</button>
    </div>
  </div>
</div>
<script>
let stage='',lastSeq=-1,curId='';
const $=id=>document.getElementById(id);

async function poll(){
  try{
    const s=await (await fetch('/api/state')).json();
    if(s.stage!==stage){stage=s.stage;renderStage(s);}
    paintList(s);
    if(s.msgSeq!==lastSeq){lastSeq=s.msgSeq;paintMsgs(s.messages);}
    if(s.curId&&s.curId!==curId){curId=s.curId;}
  }catch(e){}
}
function renderStage(s){
  const ready=s.stage==='ready';
  $('dot').className='dot '+(ready?'':'warn')+(s.stage==='error'?' bad':'');
  if(s.stage==='error'){
    $('title').textContent='连接失败';
    $('msgs').innerHTML='<div class="errbox"><div class="ico">⚠️</div>'+
      '<div class="ttl">无法连接 Instagram</div>'+
      '<div class="msg">'+esc(s.error)+'</div></div>';
    $('text').disabled=true; $('sendBtn').disabled=true;
  }else if(s.stage==='ready'){
    $('text').disabled=false; $('sendBtn').disabled=false;
  }else{
    $('title').textContent='连接中…';
  }
}
function paintList(s){
  const box=$('list');
  const list=s.threads||[];
  if(!list.length){box.innerHTML='<div class="empty">暂无会话</div>';return;}
  if(box.dataset.sig===String(list.length)+s.curId)return;
  box.dataset.sig=String(list.length)+s.curId;
  box.innerHTML=list.map(t=>
    '<div class="item'+(t.id===s.curId?' on':'')+'" onclick="openChat(\''+t.id+'\')">'+
    '<div class="t">'+esc(t.title)+'<span class="k">'+t.kind+'</span></div>'+
    '<div class="s">'+esc(t.last||'（无消息）')+'</div></div>').join('');
}
function paintMsgs(msgs){
  const box=$('msgs');
  if(!msgs||!msgs.length){box.innerHTML='<div class="empty">这个会话还没有消息</div>';return;}
  const atBottom=box.scrollHeight-box.scrollTop-box.clientHeight<100;
  box.innerHTML=msgs.map(m=>{
    const t=new Date(m.date*1000);
    const hh=String(t.getHours()).padStart(2,'0'),mm=String(t.getMinutes()).padStart(2,'0');
    return '<div class="bubble '+(m.out?'out':'in')+'">'+esc(m.text)+
      '<div class="time">'+hh+':'+mm+'</div></div>';
  }).join('');
  if(atBottom)box.scrollTop=box.scrollHeight;
}
function esc(s){return (s||'').replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));}
async function openChat(id){
  const r=await fetch('/api/open',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id})});
  const j=await r.json().catch(()=>({}));
  if(!r.ok){alert(j.error||'打开失败');return;}
  $('title').textContent=j.title||'对话';
  lastSeq=-1; poll();
}
async function send(){
  if(!curId){alert('先选一个会话');return;}
  const text=$('text').value;
  if(!text.trim())return;
  $('sendBtn').disabled=true;
  try{
    const r=await fetch('/api/send',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:curId,text})});
    const j=await r.json().catch(()=>({}));
    if(!r.ok){alert(j.error||'发送失败');return;}
    $('text').value='';
    poll();
  }finally{$('sendBtn').disabled=false;}
}
async function refresh(){
  await fetch('/api/refresh',{method:'POST'});
  $('list').dataset.sig=''; poll();
}
setInterval(poll,1000); poll();
</script></body></html>`
