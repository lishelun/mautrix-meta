package main

import (
	"context"
	"database/sql"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/cookies"
	"go.mau.fi/mautrix-meta/pkg/messagix/methods"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waMediaTransport"
	"go.mau.fi/whatsmeow/proto/waMsgApplication"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	wmtypes "go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"maunium.net/go/mautrix/bridgev2"
	"google.golang.org/protobuf/proto"
)

type ChatMsg struct {
	ID   string `json:"id"`
	Out  bool   `json:"out"`
	Text string `json:"text"`
	Date int64  `json:"date"`
	Kind     string `json:"kind,omitempty"`
	URL      string `json:"url,omitempty"`
	ServerID string `json:"serverId,omitempty"`
	Quote    string `json:"quote,omitempty"`
	Read     bool   `json:"read,omitempty"`
}

type SentPending struct {
	Text    string
	SentAt  int64
}

type Thread struct {
	Key    int64  `json:"key"`
	Title  string `json:"title"`
	Kind   string `json:"kind"`
	Last   string `json:"last"`
	LastAt int64  `json:"lastAt"`
}

type ConnReq struct {
	XS       string `json:"xs"`
	CUser    string `json:"cuser"`
	Datr     string `json:"datr"`
	SB       string `json:"sb"`
	FR       string `json:"fr"`
	Proxy    string `json:"proxy"`
	Platform string `json:"platform"`
	Extra    map[string]string `json:"extra"`
}

// autoResume 启动时自动恢复最近使用的账号（仅 cookies 完整的）
func (a *App) autoResume() {
	entries, err := os.ReadDir("accounts")
	if err != nil {
		return
	}
	var best string
	var bestTime time.Time
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		info, ierr := e.Info()
		if ierr != nil {
			continue
		}
		if best == "" || info.ModTime().After(bestTime) {
			best = e.Name()
			bestTime = info.ModTime()
		}
	}
	if best == "" {
		return
	}
	b, rerr := os.ReadFile("accounts/" + best + "/cookies.json")
	if rerr != nil {
		return
	}
	var vals map[string]string
	if json.Unmarshal(b, &vals) != nil || vals["c_user"] == "" {
		return
	}
	if len(vals["xs"]) < 50 {
		fmt.Printf("[恢复] 跳过 %s：cookies 不完整（xs 仅 %d 位），需重新登录\n", best, len(vals["xs"]))
		return
	}
	fmt.Printf("[恢复] 自动恢复账号 %s（xs %d 位）\n", best, len(vals["xs"]))
	go a.doConnect(ConnReq{
		XS: vals["xs"], CUser: vals["c_user"], Datr: vals["datr"],
		SB: vals["sb"], FR: vals["fr"],
		Proxy:    DefaultProxy,
		Platform: "messenger",
	})
}

// accountDir 返回账号独立的存储目录（多账号隔离）
func accountDir(cuser string) string {
	base := "accounts"
	if cuser != "" {
		base = "accounts/" + cuser
	}
	_ = os.MkdirAll(base, 0o755)
	return base
}

// 账号密码登录会话（保持 messengerlite 状态机）
var loginMu sync.Mutex
var loginClient *messagix.Client
var loginProxy string
var loginPlatform = "messenger"

// DefaultProxy 默认代理（自动恢复时使用）
var DefaultProxy = func() string {
	if v := os.Getenv("META_PROXY"); v != "" {
		return v
	}
	return "http://127.0.0.1:10808"
}()

// 姓名查询用信号量防并发，熔断防反复卡死
var nameSem = make(chan struct{}, 1)
var nameQueryBroken atomic.Bool

type App struct {
	mu       sync.RWMutex
	client   *messagix.Client
	platform string
	stage    string
	errMsg   string
	threads  []Thread
	rawMap   map[int64]*table.LSDeleteThenInsertThread
	curKey   int64
	curTitle string
	msgsByThread map[int64][]ChatMsg
	msgSeq   int64
	e2ee     *whatsmeow.Client
	e2eeInfo string
	cookieStr string
	proxyAddr string
	cuser     string
	autoRead  bool
	nameCache map[int64]string
}

func main() {
	app := &App{stage: "need_login", platform: "facebook", autoRead: true, rawMap: map[int64]*table.LSDeleteThenInsertThread{}}
	app.loadThreadStore()
	go func() {
		time.Sleep(500 * time.Millisecond)
		app.autoResume()
	}()

	xs := strings.TrimSpace(os.Getenv("FB_XS"))
	cuser := strings.TrimSpace(os.Getenv("FB_CUSER"))
	datr := strings.TrimSpace(os.Getenv("FB_DATR"))
	if xs != "" && cuser != "" && datr != "" {
		go app.doConnect(ConnReq{
			XS: xs, CUser: cuser, Datr: datr,
			SB: os.Getenv("FB_SB"), FR: os.Getenv("FB_FR"),
			Proxy: os.Getenv("META_PROXY"), Platform: os.Getenv("META_PLATFORM"),
		})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", app.index)
	mux.HandleFunc("/api/state", app.state)
	mux.HandleFunc("/api/connect", app.connectHandler)
	mux.HandleFunc("/api/add", app.addHandler)
	mux.HandleFunc("/api/sendmedia", app.sendMediaHandler)
	mux.HandleFunc("/api/upload", app.uploadHandler)
	mux.HandleFunc("/api/accounts", app.accountsHandler)
	mux.HandleFunc("/api/logout", app.logoutHandler)
	mux.HandleFunc("/api/switch", app.switchHandler)
	mux.HandleFunc("/api/login", app.loginHandler)
	mux.HandleFunc("/api/login/step", app.loginStepHandler)
	mux.HandleFunc("/api/settings", app.settingsHandler)
	mux.HandleFunc("/api/markread", app.markReadHandler)
	mux.HandleFunc("/api/react", app.reactHandler)
	mux.HandleFunc("/api/edit", app.editHandler)
	mux.HandleFunc("/api/unsend", app.unsendHandler)
	mux.Handle("/media/", http.StripPrefix("/media/", http.FileServer(http.Dir("media"))))
	mux.HandleFunc("/api/open", app.openChat)
	mux.HandleFunc("/api/send", app.sendHandler)
	mux.HandleFunc("/api/refresh", app.refreshHandler)

	addr := "127.0.0.1:8897"
	fmt.Printf("打开 http://%s\n", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		fmt.Println("服务退出:", err)
	}
}

func (a *App) connectHandler(w http.ResponseWriter, r *http.Request) {
	var req ConnReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}
	if strings.TrimSpace(req.XS) == "" || strings.TrimSpace(req.CUser) == "" || strings.TrimSpace(req.Datr) == "" {
		writeErr(w, "xs / c_user / datr 三项必填")
		return
	}

	a.mu.RLock()
	busy := a.stage == "connecting"
	a.mu.RUnlock()
	if busy {
		writeErr(w, "正在连接中，请稍候")
		return
	}

	go a.doConnect(req)
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

func (a *App) doConnect(req ConnReq) {
	a.connectWithClient(req, nil)
}

// connectWithClient existing 非空时复用登录拿到的 client（已带 native session）
func (a *App) connectWithClient(req ConnReq, existing *messagix.Client) {
	logger := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05"}).
		With().Timestamp().Logger().Level(zerolog.InfoLevel)

	a.mu.Lock()
	a.stage = "connecting"
	a.errMsg = ""
	if req.Platform == "messenger" {
		a.platform = "messenger"
	} else {
		a.platform = "facebook"
	}
	a.mu.Unlock()

	var plat types.Platform
	if req.Platform == "messenger" {
		plat = types.Messenger
	} else {
		plat = types.Facebook
	}

	proxy := strings.TrimSpace(req.Proxy)

	var client *messagix.Client
	if existing != nil {
		// 登录场景：直接复用（已含 native session 和代理）
		client = existing
		logger.Info().Msg("复用登录时的 client（native session 已就绪）")
	} else {
		c := &cookies.Cookies{Platform: plat}
		values := map[cookies.MetaCookieName]string{
			cookies.FBCookieXS:     strings.TrimSpace(req.XS),
			cookies.FBCookieCUser:  strings.TrimSpace(req.CUser),
			cookies.MetaCookieDatr: strings.TrimSpace(req.Datr),
		}
		if v := strings.TrimSpace(req.SB); v != "" {
			values[cookies.FBCookieSB] = v
		}
		if v := strings.TrimSpace(req.FR); v != "" {
			values[cookies.FBCookieFR] = v
		}
		// 整串粘贴时带入的全部 cookie（含非标准字段，提升认证成功率）
		for k, v := range req.Extra {
			if v != "" {
				values[cookies.MetaCookieName(k)] = v
			}
		}
		c.UpdateValues(values)
		client = messagix.NewClient(c, logger, &messagix.Config{})
		if proxy != "" {
			if err := client.GetHTTP().SetProxy(proxy); err != nil {
				a.setErr("设置代理失败: " + err.Error())
				return
			}
			logger.Info().Str("proxy", proxy).Msg("已启用代理")
		}
	}

	client.SetEventHandler(func(ctx context.Context, evt any) {})

	a.mu.Lock()
	a.client = client
	a.cuser = strings.TrimSpace(req.CUser)
	a.proxyAddr = proxy
	a.cookieStr = fmt.Sprintf("c_user=%s; xs=%s; datr=%s; sb=%s",
		strings.TrimSpace(req.CUser), strings.TrimSpace(req.XS),
		strings.TrimSpace(req.Datr), strings.TrimSpace(req.SB))
	a.mu.Unlock()

	ctx := context.Background()

	// 关键：先拉页面（填充 configs 与 socket.UserID），再连 WebSocket
	_, tbl, err := client.LoadMessagesPage(ctx)
	if err != nil {
		raw := err.Error()
		// 认证类错误才致命；LS 同步 / graphql 服务器错误可以忽略（会话列表本来就拿不到）
		if strings.Contains(raw, "checkpoint") || strings.Contains(raw, "login.php") ||
			strings.Contains(raw, "token is no longer valid") || strings.Contains(raw, "redirect") {
			a.setErr("需要登录验证：cookies 可能不完整或已过期。请重新登录。")
			return
		}
		logger.Warn().Str("err", truncate(raw, 160)).Msg("LS 同步失败（忽略，继续建立连接）")
	}
	if tbl != nil {
		logger.Info().Msg("页面加载成功")
		a.applyTable(tbl)
	} else {
		logger.Info().Msg("页面加载成功（会话列表为空，走 E2EE 通道）")
	}

	// 关键：此时服务端已回写 Set-Cookie，保存这份完整的 cookies 供下次冷启动恢复
	if cuser := strings.TrimSpace(req.CUser); cuser != "" {
		got := client.GetCookies().GetAll()
		if len(got) > 0 {
			m := map[string]string{}
			for k, v := range got {
				m[string(k)] = v
			}
			xsLen := len(m["xs"])
			dir := accountDir(cuser)
			if b, e := json.MarshalIndent(m, "", "  "); e == nil {
				_ = os.WriteFile(dir+"/cookies.json", b, 0o600)
				logger.Info().Int("xs_len", xsLen).Int("fields", len(m)).Msg("已保存补全后的 cookies")
			}
		}
	}

	go func() {
		if err := client.Connect(ctx); err != nil {
			logger.Warn().Err(err).Msg("WebSocket 退出（HTTP 收发不受影响）")
		}
	}()

	for i := 0; i < 20; i++ {
		if client.IsAuthenticatedAndLoaded() {
			break
		}
		time.Sleep(time.Second)
	}

	// 加载该账号自己的会话列表
	a.loadThreadStore()

	a.setupE2EE(ctx, client, logger, req.CUser, proxy)

	a.mu.Lock()
	a.stage = "ready"
	a.mu.Unlock()
	logger.Info().Str("platform", req.Platform).Msg("就绪")
}

// setupE2EE 注册设备并连接加密通道，用于实时收发
func (a *App) setupE2EE(ctx context.Context, client *messagix.Client, logger zerolog.Logger, cuser, proxy string) {
	fbid, err := strconv.ParseInt(strings.TrimSpace(cuser), 10, 64)
	if err != nil || fbid == 0 {
		a.setE2EEInfo("c_user 解析失败，跳过 E2EE")
		return
	}

	db, err := sql.Open("sqlite3", "meta-e2ee.db?_foreign_keys=on&_busy_timeout=5000")
	if err != nil {
		a.setE2EEInfo("打开设备库失败: " + err.Error())
		return
	}
	devStore := sqlstore.NewWithDB(db, "sqlite3", waLog.Zerolog(logger.With().Str("comp", "wa").Logger()))
	if err := devStore.Upgrade(ctx); err != nil {
		a.setE2EEInfo("设备库升级失败: " + err.Error())
		return
	}

	var device *store.Device
	isNew := false
	if devices, derr := devStore.GetAllDevices(ctx); derr == nil && len(devices) > 0 {
		device = devices[0]
		// 设备必须属于当前登录账号，否则会被服务端 401 登出
		if device.ID == nil || device.ID.User != strings.TrimSpace(cuser) {
			fmt.Printf("[E2EE] 设备 %v 与当前账号 %s 不符，重新注册\n", device.ID, cuser)
			device = devStore.NewDevice()
			isNew = true
		} else {
			fmt.Println("[E2EE] 复用已有设备 ID:", device.ID)
		}
	} else {
		device = devStore.NewDevice()
		isNew = true
	}
	device.Platform = "facebook"
	client.SetDevice(device)

	if isNew {
		logger.Info().Int64("fbid", fbid).Msg("注册 E2EE 设备…")
		if err := client.RegisterE2EE(ctx, fbid); err != nil {
			a.setE2EEInfo("E2EE 注册失败: " + err.Error())
			logger.Error().Err(err).Msg("RegisterE2EE 失败")
			return
		}
		_ = device.Save(ctx)
		logger.Info().Msg("E2EE 设备注册成功")
	}

	e2ee, err := client.PrepareE2EEClient()
	if err != nil {
		a.setE2EEInfo("准备 E2EE 客户端失败: " + err.Error())
		return
	}
	if proxy != "" {
		e2ee.SetProxyAddress(proxy)
	}

	e2ee.AddEventHandler(func(evt any) {
		fmt.Printf("[E2EE] 事件 %T\n", evt)
		switch v := evt.(type) {
		case *events.FBMessage:
			text := extractFBText(v)
			fmt.Printf("[消息] chat=%s sender=%s fromMe=%v id=%q ts=%v\n",
				v.Info.Chat.User, v.Info.Sender.User, v.Info.IsFromMe, v.Info.ID, v.Info.Timestamp)
			if v.Info.PushName != "" {
				a.setThreadName(fbidOf(v.Info.Chat.User), v.Info.PushName)
			}
			threadID := v.Info.Chat.User
			fmt.Printf("[E2EE] FBMessage chat=%s from=%s fromMe=%v text=%q\n",
				threadID, v.Info.Sender.User, v.Info.IsFromMe, truncate(text, 60))
			if text != "" {
				a.onE2EEMessage(threadID, text, v.Info.IsFromMe, string(v.Info.ID))
			}
		case *events.UndecryptableMessage:
			fmt.Printf("[E2EE] 无法解密 chat=%s reason=%s\n", v.Info.Chat.User, v.DecryptFailMode)
		case *events.Message:
			text := ""
			if v.Message != nil {
				text = v.Message.GetConversation()
				if text == "" && v.Message.ExtendedTextMessage != nil {
					text = v.Message.ExtendedTextMessage.GetText()
				}
			}
			if text == "" {
				return
			}
			threadID := v.Info.Chat.User
			a.onE2EEMessage(threadID, text, v.Info.IsFromMe, string(v.Info.ID))
			fmt.Printf("[E2EE] %s: %s\n", threadID, truncate(text, 50))
		case *events.Receipt:
			fmt.Printf("[回执] type=%s chat=%s ids=%v\n", v.Type, v.Chat.User, v.MessageIDs)
			chatUser := v.Chat.User
			if chatUser == "" {
				chatUser = v.MessageSender.User
			}
			if v.Type == wmtypes.ReceiptTypeRead || v.Type == wmtypes.ReceiptTypeReadSelf {
				// 先按 ID 精确匹配
				a.markMessagesRead(fbidOf(chatUser), v.MessageIDs, v.Type)
				// 再按时间兜底（服务端 ID 与我们生成的 ID 可能不一致）
				a.markLastOutRead(fbidOf(chatUser))
			}
		case *events.Connected:
			a.setE2EEInfo("已连接（加密通道）")
			logger.Info().Msg("E2EE 通道已连接")
		case *events.Disconnected:
			a.setE2EEInfo("加密通道断开")
		case *events.LoggedOut:
			a.setE2EEInfo("加密通道登出（需重新登录）")
		}
	})

	if err := e2ee.Connect(); err != nil {
		a.setE2EEInfo("E2EE 连接失败: " + err.Error())
		logger.Error().Err(err).Msg("E2EE Connect 失败")
		return
	}

	a.mu.Lock()
	a.e2ee = e2ee
	a.mu.Unlock()
	a.setE2EEInfo("加密通道连接中…")
	logger.Info().Msg("E2EE 客户端已启动")
}

func (a *App) setE2EEInfo(s string) {
	a.mu.Lock()
	a.e2eeInfo = s
	a.mu.Unlock()
	fmt.Println("[E2EE]", s)
}

// fetchName 通过 GetContactsFullTask 查询联系人姓名（带缓存 + 熔断）
func (a *App) fetchName(fbid int64) string {
	a.mu.RLock()
	if n, ok := a.nameCache[fbid]; ok && n != "" {
		a.mu.RUnlock()
		return n
	}
	client := a.client
	a.mu.RUnlock()
	if client == nil || fbid == 0 {
		return ""
	}
	if nameQueryBroken.Load() {
		return ""
	}

	// 非阻塞获取查询权（拿不到说明上一次还没结束，直接放弃）
	select {
	case nameSem <- struct{}{}:
	case <-time.After(2 * time.Second):
		fmt.Println("[名字] 上一次查询未结束，跳过本次")
		return ""
	}
	defer func() { <-nameSem }()

	result := make(chan string, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				result <- ""
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		resp, err := client.ExecuteTasks(ctx, &socket.GetContactsFullTask{ContactID: fbid})
		if err != nil || resp == nil || len(resp.LSDeleteThenInsertContact) == 0 {
			result <- ""
			return
		}
		info := resp.LSDeleteThenInsertContact[0]
		name := info.GetName()
		if name == "" {
			name = info.GetUsername()
		}
		result <- name
	}()

	var name string
	select {
	case name = <-result:
	case <-time.After(10 * time.Second):
		fmt.Println("[名字] 查询超时（ExecuteTasks 卡住），熔断：后续不再尝试查名字")
		nameQueryBroken.Store(true)
		return ""
	}
	if name == "" {
		return ""
	}

	a.mu.Lock()
	if a.nameCache == nil {
		a.nameCache = map[int64]string{}
	}
	a.nameCache[fbid] = name
	a.mu.Unlock()
	fmt.Printf("[名字] %d -> %s\n", fbid, name)
	return name
}

// markMessagesRead 更新本地消息的已读状态
func (a *App) markMessagesRead(fbid int64, ids []wmtypes.MessageID, typ wmtypes.ReceiptType) {
	if fbid == 0 || len(ids) == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	list := a.msgsByThread[fbid]
	set := map[string]bool{}
	for _, id := range ids {
		set[string(id)] = true
	}
	changed := false
	for i := range list {
		if list[i].Out && (set[list[i].ServerID] || set[list[i].ID]) && !list[i].Read {
			list[i].Read = true
			changed = true
		}
	}
	if changed {
		a.msgSeq++
		fmt.Printf("[已读] %d 的消息被读取（%s）\n", fbid, typ)
	}
}

// markLastOutRead 兜底：read 回执时把最后一条未读的己方消息标为已读
func (a *App) markLastOutRead(fbid int64) {
	if fbid == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	list := a.msgsByThread[fbid]
	for i := len(list) - 1; i >= 0; i-- {
		if list[i].Out && !list[i].Read {
			list[i].Read = true
			a.msgSeq++
			fmt.Printf("[已读] 兜底标记第 %d 条为已读\n", i+1)
			return
		}
	}
}

// markChatRead 打开会话时把对方的消息标记为已读并发回执
func (a *App) markChatRead(fbid int64, force bool) {
	a.mu.RLock()
	e2ee := a.e2ee
	auto := a.autoRead
	list := append([]ChatMsg(nil), a.msgsByThread[fbid]...)
	a.mu.RUnlock()
	if !force && !auto {
		return   // 自动已读已关闭
	}
	if e2ee == nil || len(list) == 0 {
		return
	}
	ids := []wmtypes.MessageID{}
	for _, m := range list {
		if !m.Out && m.ServerID != "" && m.Kind == "" {
			ids = append(ids, wmtypes.MessageID(m.ServerID))
		}
	}
	if len(ids) == 0 {
		return
	}
	jid := wmtypes.NewJID(strconv.FormatInt(fbid, 10), wmtypes.MessengerServer)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := e2ee.MarkRead(ctx, ids, time.Now(), jid, jid); err != nil {
		fmt.Printf("[已读] 发送回执失败: %v\n", err)
		return
	}
	fmt.Printf("[已读] 已向 %d 发送 %d 条已读回执\n", fbid, len(ids))
}

// setThreadName 用消息里带的昵称更新会话标题
func (a *App) setThreadName(fbid int64, name string) {
	if fbid == 0 || name == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	changed := false
	for i := range a.threads {
		if a.threads[i].Key == fbid && a.threads[i].Title != name {
			a.threads[i].Title = name
			changed = true
		}
	}
	if a.curKey == fbid && a.curTitle != name {
		a.curTitle = name
		changed = true
	}
	if changed {
		a.saveThreadStoreLocked()
		a.msgSeq++
	}
}

// parseFBID 从 URL 或纯数字中提取 Facebook ID
func parseFBID(input string) int64 {
	s := strings.TrimSpace(input)
	if s == "" {
		return 0
	}
	if id, err := strconv.ParseInt(s, 10, 64); err == nil && id > 0 {
		return id
	}
	if m := regexp.MustCompile(`[?&]id=(\d+)`).FindStringSubmatch(s); len(m) > 1 {
		if id, err := strconv.ParseInt(m[1], 10, 64); err == nil {
			return id
		}
	}
	if m := regexp.MustCompile(`/messages/(?:e2ee/)?t/(\d+)`).FindStringSubmatch(s); len(m) > 1 {
		if id, err := strconv.ParseInt(m[1], 10, 64); err == nil {
			return id
		}
	}
	if m := regexp.MustCompile(`(\d{10,})`).FindStringSubmatch(s); len(m) > 1 {
		if id, err := strconv.ParseInt(m[1], 10, 64); err == nil {
			return id
		}
	}
	return 0
}

// refreshThreadName 异步补全会话名
func (a *App) refreshThreadName(fbid int64) {
	name := a.fetchName(fbid)
	if name == "" || name == "Error" || name == "错误" {
		return
	}
	a.mu.Lock()
	for i := range a.threads {
		if a.threads[i].Key == fbid {
			a.threads[i].Title = name
		}
	}
	if a.curKey == fbid {
		a.curTitle = name
	}
	a.saveThreadStoreLocked()
	a.msgSeq++
	a.mu.Unlock()
}

func (a *App) onE2EEMessage(threadID, text string, fromMe bool, serverID string) {
	a.mu.Lock()
	fbid := fbidOf(threadID)
	if a.msgsByThread == nil {
		a.msgsByThread = map[int64][]ChatMsg{}
	}
	a.msgsByThread[fbid] = append(a.msgsByThread[fbid], ChatMsg{
		ID:   strconv.FormatInt(time.Now().UnixNano(), 10),
		Out:  fromMe,
		Text: text,
		Date: time.Now().Unix(),
		ServerID: serverID,
	})
	a.msgSeq++
	a.touchThreadLocked(threadID, text)
	// 会话还没有真实姓名时触发查询（新建的会话标题是 "用户 <id>"）
	needName := false
	if _, cached := a.nameCache[fbid]; !cached {
		for i := range a.threads {
			if a.threads[i].Key == fbid {
				title := a.threads[i].Title
				if strings.HasPrefix(title, "用户 ") || title == "" || title == "(无名)" {
					needName = true
				}
			}
		}
	}
	a.mu.Unlock()
	if needName {
		fmt.Printf("[名字] 会话 %d 无名称，触发查询\n", fbid)
		go a.refreshThreadName(fbid)
	}
}

func fbidOf(s string) int64 {
	id, _ := strconv.ParseInt(s, 10, 64)
	return id
}

// loadThreadStore 从磁盘恢复对话列表
func (a *App) loadThreadStore() {
	b, err := os.ReadFile(accountDir(a.cuser) + "/threads.json")
	if err != nil {
		return
	}
	var list []Thread
	if json.Unmarshal(b, &list) == nil && len(list) > 0 {
		a.threads = list
		fmt.Printf("[列表] 恢复 %d 个对话\n", len(list))
	}
}

// saveThreadStore 把对话列表写盘（调用方需持锁）
func (a *App) saveThreadStoreLocked() {
	b, err := json.MarshalIndent(a.threads, "", "  ")
	if err == nil {
		_ = os.WriteFile(accountDir(a.cuser)+"/threads.json", b, 0o600)
	}
}

// touchThreadLocked 把对话记录进列表（调用方需持锁）
func (a *App) touchThreadLocked(fbidStr, lastMsg string) {
	fbid, err := strconv.ParseInt(fbidStr, 10, 64)
	if err != nil || fbid == 0 {
		return
	}
	now := time.Now().UnixMilli()
	for i := range a.threads {
		if a.threads[i].Key == fbid {
			a.threads[i].Last = truncate(lastMsg, 60)
			a.threads[i].LastAt = now
			// 提到最前
			t := a.threads[i]
			a.threads = append(a.threads[:i], a.threads[i+1:]...)
			a.threads = append([]Thread{t}, a.threads...)
			a.saveThreadStoreLocked()
			return
		}
	}
	a.threads = append([]Thread{{
		Key: fbid, Title: "用户 " + fbidStr, Kind: "私聊",
		Last: truncate(lastMsg, 60), LastAt: now,
	}}, a.threads...)
	a.saveThreadStoreLocked()
}

func (a *App) applyTable(tbl *table.LSTable) {
	if tbl == nil {
		return
	}
	fmt.Printf("[LS表] thread=%d upsertMsg=%d insertMsg=%d snippet=%d contact=%d range=%d\n",
		len(tbl.LSDeleteThenInsertThread), len(tbl.LSUpsertMessage),
		len(tbl.LSInsertMessage), len(tbl.LSUpdateThreadSnippet),
		len(tbl.LSDeleteThenInsertContact), len(tbl.LSUpsertInboxThreadsRange))
	var list []Thread
	raw := map[int64]*table.LSDeleteThenInsertThread{}
	for _, t := range tbl.LSDeleteThenInsertThread {
		title := t.ThreadName
		if title == "" {
			title = "(无名)"
		}
		kind := "私聊"
		if strings.Contains(strings.ToLower(string(t.ThreadType)), "group") {
			kind = "群聊"
		}
		list = append(list, Thread{
			Key: t.ThreadKey, Title: title, Kind: kind,
			Last:   truncate(strings.ReplaceAll(t.Snippet, "\n", " "), 60),
			LastAt: t.LastActivityTimestampMs,
		})
		raw[t.ThreadKey] = t
	}
	sort.SliceStable(list, func(i, j int) bool { return list[i].LastAt > list[j].LastAt })

	a.mu.Lock()
	// 合并：保留 E2EE 累积的对话，用 LS 数据覆盖同名项
	merged := map[int64]Thread{}
	for _, t := range a.threads {
		merged[t.Key] = t
	}
	for _, t := range list {
		merged[t.Key] = t
	}
	out := make([]Thread, 0, len(merged))
	for _, t := range merged {
		out = append(out, t)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].LastAt > out[j].LastAt })
	a.threads = out
	a.rawMap = raw
	a.saveThreadStoreLocked()
	a.mu.Unlock()
}

func (a *App) setErr(msg string) {
	a.mu.Lock()
	a.stage = "error"
	a.errMsg = msg
	a.mu.Unlock()
	fmt.Println("ERR", msg)
}

func (a *App) loadThreads(ctx context.Context) {
	a.mu.RLock()
	client := a.client
	a.mu.RUnlock()
	if client == nil {
		return
	}
	_, tbl, err := client.LoadMessagesPage(ctx)
	if err != nil {
		return
	}
	a.applyTable(tbl)
}

func (a *App) index(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Write([]byte(pageHTML))
}

func (a *App) state(w http.ResponseWriter, r *http.Request) {
	a.mu.RLock()
	resp := map[string]any{
		"stage": a.stage, "error": a.errMsg, "platform": a.platform,
		"threads": a.threads, "curKey": a.curKey, "curTitle": a.curTitle,
		"messages": a.msgsByThread[a.curKey], "msgSeq": a.msgSeq, "e2ee": a.e2eeInfo, "cuser": a.cuser, "autoRead": a.autoRead,
	}
	a.mu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// addHandler 通过链接或 ID 新建对话
// loginHandler 账号密码登录（第一步）
func (a *App) loginHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
		Proxy    string `json:"proxy"`
		Platform string `json:"platform"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}
	if strings.TrimSpace(req.Username) == "" || req.Password == "" {
		writeErr(w, "账号和密码必填")
		return
	}

	logger := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05"}).
		With().Timestamp().Logger().Level(zerolog.InfoLevel)

	loginMu.Lock()
	defer loginMu.Unlock()

	// 登录新账号前先断开当前连接（避免两个 client 并存）
	a.mu.Lock()
	oldClient := a.client
	oldE2EE := a.e2ee
	a.client = nil
	a.e2ee = nil
	a.mu.Unlock()
	go func() {
		if oldE2EE != nil {
			oldE2EE.Disconnect()
		}
		if oldClient != nil {
			oldClient.Disconnect()
		}
	}()

	loginProxy = strings.TrimSpace(req.Proxy)
	loginPlatform = strings.TrimSpace(req.Platform)
	if loginPlatform == "" {
		loginPlatform = "messenger"
	}
	ck := &cookies.Cookies{Platform: types.MessengerLiteAndroid}
	loginClient = messagix.NewClient(ck, logger, &messagix.Config{})
	if loginProxy != "" {
		if err := loginClient.GetHTTP().SetProxy(loginProxy); err != nil {
			writeErr(w, "代理设置失败: "+err.Error())
			return
		}
		fmt.Println("[登录] 使用代理:", loginProxy)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	step, newCookies, err := loginClient.MessengerLite.DoLoginSteps(ctx, map[string]string{
		"username": req.Username,
		"password": req.Password,
	})
	if err != nil {
		writeErr(w, "登录失败: "+err.Error())
		return
	}
	a.handleLoginResult(w, step, newCookies)
}

// loginStepHandler 提交验证码/二次确认等
func (a *App) loginStepHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Field string `json:"field"`
		Value string `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}
	if req.Field == "" {
		writeErr(w, "缺少字段名")
		return
	}

	loginMu.Lock()
	defer loginMu.Unlock()
	if loginClient == nil {
		writeErr(w, "没有进行中的登录，请重新开始")
		return
	}
	show := req.Value
	if len(show) > 6 {
		show = show[:3] + "***"
	}
	fmt.Printf("[登录] 提交 %s=%q 长度=%d\n", req.Field, show, len(req.Value))

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	step, newCookies, err := loginClient.MessengerLite.DoLoginSteps(ctx, map[string]string{
		req.Field: req.Value,
	})
	if err != nil {
		writeErr(w, "提交失败: "+err.Error())
		return
	}
	a.handleLoginResult(w, step, newCookies)
}

// handleLoginResult 统一处理登录返回
func (a *App) handleLoginResult(w http.ResponseWriter, step *bridgev2.LoginStep, ck *cookies.Cookies) {

	if ck != nil {
		// 登录成功 → 必须先换成 native session 才能用于网页版通道
		if missing := ck.GetMissingCookieNames(); len(missing) > 0 {
			fmt.Printf("[登录] cookies 缺字段: %v\n", missing)
		}

		ctx2, cancel2 := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel2()

		dev := loginClient.MessengerLite.GetLoginDevice()
		nativeCookies, nativeSession, err := loginClient.MessengerLite.ExchangeCookiesForNativeSession(ctx2, ck, &dev)
		if err != nil {
			fmt.Printf("[登录] 交换 session 失败: %v\n", err)
			writeErr(w, "登录成功但换取 session 失败: "+err.Error())
			return
		}
		loginClient.MessengerLite.SetLoginDevice(&dev)
		// 关键 1：Lite 平台必须设置 native session
		loginClient.MessengerLite.SetNativeSession(nativeSession)
		// 关键 2：把交换后的 cookies 灌进 client（LoadMessagesPage 用它判断登录态）
		loginClient.GetCookies().UpdateValues(nativeCookies.GetAll())
		fmt.Println("[登录] native session 已设置，cookies 已更新到 client")

		vals := nativeCookies.GetAll()
		keys := []string{}
		for k := range vals {
			keys = append(keys, string(k))
		}
		fmt.Printf("[登录] 交换后的 cookies 字段: %v\n", keys)

		// 按账号保存：cookies / native session / 登录设备
		dir := accountDir(vals[cookies.FBCookieCUser])
		// 保存登录返回的原始 web cookies（native cookies 的 xs 不完整，不能用于网页通道）
		webVals := ck.GetAll()
		webMap := map[string]string{}
		for k, v := range webVals {
			webMap[string(k)] = v
		}
		if b, err := json.MarshalIndent(webMap, "", "  "); err == nil {
			_ = os.WriteFile(dir+"/cookies.json", b, 0o600)
			fmt.Printf("[登录] 已保存 web cookies（%d 个字段）\n", len(webMap))
		}
		if b, err := json.MarshalIndent(vals, "", "  "); err == nil {
			_ = os.WriteFile(dir+"/native-cookies.json", b, 0o600)
		}
		if nativeSession != nil {
			if b, err := json.MarshalIndent(nativeSession, "", "  "); err == nil {
				_ = os.WriteFile(dir+"/session.json", b, 0o600)
			}
		}
		loginDev := loginClient.MessengerLite.GetLoginDevice()
		if b, err := json.MarshalIndent(loginDev, "", "  "); err == nil {
			_ = os.WriteFile(dir+"/device.json", b, 0o600)
		}
		fmt.Printf("[登录] 已保存到 %s（cookies/session/device）\n", dir)

		req := ConnReq{
			XS:       webMap["xs"],
			CUser:    webMap["c_user"],
			Datr:     webMap["datr"],
			SB:       webMap["sb"],
			FR:       webMap["fr"],
			Proxy:    loginProxy,
			Platform: loginPlatform,
		}
		fmt.Printf("[登录] 成功，c_user=%s xs长度=%d\n", req.CUser, len(req.XS))
		if req.CUser == "" || req.XS == "" {
			writeErr(w, "登录成功但 cookies 不完整（缺 c_user 或 xs）")
			return
		}
		go a.connectWithClient(req, loginClient)
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "stage": "connecting"})
		return
	}

	if step == nil {
		json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "未知状态"})
		return
	}

	// 需要用户输入
	fields := []map[string]any{}
	if step.UserInputParams != nil {
		for _, f := range step.UserInputParams.Fields {
			opts := []map[string]string{}
			for _, o := range f.Options {
				opts = append(opts, map[string]string{
					"value": o.Value,
					"label": o.Label.String(),
				})
			}
			fields = append(fields, map[string]any{
				"id":      f.ID,
				"type":    string(f.Type),
				"label":   f.Name.String(),
				"options": opts,
			})
		}
	}
	fmt.Printf("[登录] 需要输入: step=%s fields=%v\n", step.StepID, fields)
	json.NewEncoder(w).Encode(map[string]any{
		"ok":        false,
		"needInput": true,
		"stepId":    step.StepID,
		"message":   step.Instructions.String(),
		"fields":    fields,
	})
}

// accountsHandler 列出所有已登录账号
// settingsHandler 更新设置
func (a *App) settingsHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AutoRead *bool `json:"autoRead"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}
	a.mu.Lock()
	if req.AutoRead != nil {
		a.autoRead = *req.AutoRead
	}
	cur := a.autoRead
	a.mu.Unlock()
	fmt.Printf("[设置] 自动已读 = %v\n", cur)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "autoRead": cur})
}

// markReadHandler 手动标记当前会话已读
func (a *App) markReadHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key int64 `json:"key"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.Key == 0 {
		a.mu.RLock()
		req.Key = a.curKey
		a.mu.RUnlock()
	}
	if req.Key == 0 {
		writeErr(w, "没有选中会话")
		return
	}
	go a.markChatRead(req.Key, true)   // 手动点击无视开关
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

func (a *App) accountsHandler(w http.ResponseWriter, r *http.Request) {
	entries, err := os.ReadDir("accounts")
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`[]`))
		return
	}
	a.mu.RLock()
	cur := a.cuser
	a.mu.RUnlock()

	type acct struct {
		CUser    string `json:"cuser"`
		Title    string `json:"title"`
		Platform string `json:"platform"`
		Current  bool   `json:"current"`
	}
	list := []acct{}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		cuser := e.Name()
		item := acct{CUser: cuser, Title: cuser, Platform: "messenger", Current: cuser == cur}
		if b, err := os.ReadFile("accounts/" + cuser + "/cookies.json"); err == nil {
			var vals map[string]string
			if json.Unmarshal(b, &vals) == nil {
				if n := vals["c_user"]; n != "" {
					item.CUser = n
				}
			}
		}
		// 用会话列表里的名字做显示名
		if b, err := os.ReadFile("accounts/" + cuser + "/threads.json"); err == nil {
			var ts []Thread
			if json.Unmarshal(b, &ts) == nil && len(ts) > 0 {
				item.Title = cuser
			}
		}
		list = append(list, item)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(list)
}

// logoutHandler 退出当前账号
func (a *App) logoutHandler(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	client := a.client
	e2ee := a.e2ee
	a.client = nil
	a.e2ee = nil
	a.e2eeInfo = ""
	a.stage = "need_login"
	a.errMsg = ""
	a.cuser = ""
	a.curKey = 0
	a.curTitle = ""
	a.threads = nil
	a.rawMap = map[int64]*table.LSDeleteThenInsertThread{}
	a.msgsByThread = nil
	a.msgSeq++
	a.mu.Unlock()

	go func() {
		if e2ee != nil {
			e2ee.Disconnect()
		}
		if client != nil {
			client.Disconnect()
		}
	}()
	fmt.Println("[账号] 已退出登录")
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

// switchHandler 切换到已保存的账号
func (a *App) switchHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CUser string `json:"cuser"`
		Proxy string `json:"proxy"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}
	if req.CUser == "" {
		writeErr(w, "缺少账号")
		return
	}
	dir := accountDir(req.CUser)

	// 先断开当前
	a.mu.Lock()
	oldClient := a.client
	oldE2EE := a.e2ee
	a.client = nil
	a.e2ee = nil
	a.threads = nil
	a.msgsByThread = nil
	a.stage = "connecting"
	a.errMsg = ""
	a.mu.Unlock()
	go func() {
		if oldE2EE != nil {
			oldE2EE.Disconnect()
		}
		if oldClient != nil {
			oldClient.Disconnect()
		}
	}()

	// 读 cookies
	cb, err := os.ReadFile(dir + "/cookies.json")
	if err != nil {
		writeErr(w, "该账号没有保存的 cookies，请重新登录")
		return
	}
	var vals map[string]string
	if err := json.Unmarshal(cb, &vals); err != nil {
		writeErr(w, "cookies 解析失败")
		return
	}

	logger := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05"}).
		With().Timestamp().Logger().Level(zerolog.InfoLevel)

	lc := messagix.NewClient(&cookies.Cookies{Platform: types.MessengerLiteAndroid}, logger, &messagix.Config{})
	proxy := strings.TrimSpace(req.Proxy)
	if proxy == "" {
		proxy = "http://127.0.0.1:10808"
	}
	if err := lc.GetHTTP().SetProxy(proxy); err != nil {
		writeErr(w, "代理设置失败: "+err.Error())
		return
	}

	// 恢复 native session
	if sb, err := os.ReadFile(dir + "/session.json"); err == nil {
		var sess types.NativeSession
		if json.Unmarshal(sb, &sess) == nil {
			lc.MessengerLite.SetNativeSession(&sess)
			fmt.Println("[账号] 已恢复 native session")
		}
	}
	// 恢复登录设备
	if db, err := os.ReadFile(dir + "/device.json"); err == nil {
		var dev types.MessengerLoginDevice
		if json.Unmarshal(db, &dev) == nil {
			lc.MessengerLite.SetLoginDevice(&dev)
			fmt.Println("[账号] 已恢复登录设备")
		}
	}

	// 灌入 cookies：优先 native（Lite 登录原始凭证），否则用保存的 cookies
	source := vals
	if nb, nerr := os.ReadFile(dir + "/native-cookies.json"); nerr == nil {
		var nvals map[string]string
		if json.Unmarshal(nb, &nvals) == nil && nvals["xs"] != "" {
			source = nvals
			fmt.Println("[账号] 使用 native cookies 恢复")
		}
	}
	ck := lc.GetCookies()
	for k, v := range source {
		ck.UpdateValues(map[cookies.MetaCookieName]string{cookies.MetaCookieName(k): v})
	}
	if len(source["xs"]) < 40 {
		fmt.Printf("[账号] 警告：xs 长度仅 %d，可能无法恢复网页通道\n", len(source["xs"]))
	}

	fmt.Printf("[账号] 切换到 %s（代理 %s）\n", req.CUser, proxy)
	go a.connectWithClient(ConnReq{
		XS: vals["xs"], CUser: vals["c_user"], Datr: vals["datr"], SB: vals["sb"], FR: vals["fr"],
		Proxy: proxy, Platform: "messenger",
	}, lc)

	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true,"stage":"connecting"}`))
}

func (a *App) addHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Input string `json:"input"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}
	fbid := parseFBID(req.Input)
	if fbid == 0 {
		writeErr(w, "无法识别：请粘贴 facebook.com/profile.php?id=xxx 或直接输入数字 ID")
		return
	}

	a.mu.RLock()
	client := a.e2ee
	a.mu.RUnlock()
	if client == nil {
		writeErr(w, "E2EE 通道未就绪，无法发起对话")
		return
	}

	a.mu.Lock()
	exists := false
	for i := range a.threads {
		if a.threads[i].Key == fbid {
			exists = true
			break
		}
	}
	if !exists {
		a.threads = append([]Thread{{
			Key: fbid, Title: "用户 " + strconv.FormatInt(fbid, 10),
			Kind: "私聊", Last: "（新会话）", LastAt: time.Now().UnixMilli(),
		}}, a.threads...)
		a.saveThreadStoreLocked()
		a.msgSeq++
	}
	a.mu.Unlock()

	go a.refreshThreadName(fbid)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "fbid": fbid, "existed": exists})
}

func (a *App) openChat(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key int64 `json:"key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}

	a.mu.RLock()
	t := a.rawMap[req.Key]
	a.mu.RUnlock()

	// E2EE 会话没有 LS 数据，直接以 fbid 作为会话打开
	if t == nil {
		a.mu.Lock()
		a.curKey = req.Key
		a.curTitle = "用户 " + strconv.FormatInt(req.Key, 10)
		for i := range a.threads {
			if a.threads[i].Key == req.Key && !strings.HasPrefix(a.threads[i].Title, "用户 ") {
				a.curTitle = a.threads[i].Title
			}
		}
		a.msgSeq++
		title := a.curTitle
		a.mu.Unlock()
		go a.markChatRead(req.Key, false)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "title": title, "count": 0})
		return
	}

	var msgs []ChatMsg
	if t.Snippet != "" {
		msgs = append(msgs, ChatMsg{
			ID:   "snippet-" + strconv.FormatInt(req.Key, 10),
			Out:  false,
			Text: t.Snippet + "\n\n（以上是最后一条消息摘要，完整历史待接入）",
			Date: t.LastActivityTimestampMs / 1000,
		})
	}

	a.mu.Lock()
	a.curKey = req.Key
	a.curTitle = t.ThreadName
	if a.curTitle == "" {
		a.curTitle = "(无名)"
	}
	if a.msgsByThread == nil {
		a.msgsByThread = map[int64][]ChatMsg{}
	}
	if len(a.msgsByThread[req.Key]) == 0 && len(msgs) > 0 {
		a.msgsByThread[req.Key] = msgs
	}
	a.msgSeq++
	title := a.curTitle
	a.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "title": title, "count": len(msgs)})
}

func detectMime(data []byte, fallback string) string {
	if fallback != "" {
		return fallback
	}
	if len(data) < 512 {
		return "application/octet-stream"
	}
	return http.DetectContentType(data[:512])
}

// buildMediaContent 根据类型构造 E2EE 媒体消息
func buildMediaContent(kind, filename, caption string, data []byte, uploaded whatsmeow.UploadResponse, mime string, thumbResp *whatsmeow.UploadResponse) (waConsumerApplication.ConsumerApplication_Content_Content, error) {
	// 图片宽高（少了这个 Messenger 显示空白）
	var width, height uint32
	if cfg, _, err := image.DecodeConfig(bytes.NewReader(data)); err == nil {
		width, height = uint32(cfg.Width), uint32(cfg.Height)
	}
	ts := proto.Int64(time.Now().Unix())
	integral := &waMediaTransport.WAMediaTransport_Integral{
		FileSHA256:        uploaded.FileSHA256,
		MediaKey:          uploaded.MediaKey,
		FileEncSHA256:     uploaded.FileEncSHA256,
		DirectPath:        &uploaded.DirectPath,
		MediaKeyTimestamp: ts,
	}
	fileLen := proto.Uint64(uint64(len(data)))
	mimePtr := &mime
	capt := &waCommon.MessageText{Text: proto.String(caption)}
	emptyCapt := &waCommon.MessageText{}

	anc := &waMediaTransport.WAMediaTransport_Ancillary{
		FileLength: fileLen,
		Mimetype:   mimePtr,
		ObjectID:   &uploaded.ObjectID,
		// 关键：Messenger iOS/Android 没有 thumbnail 就拒绝显示
		Thumbnail: &waMediaTransport.WAMediaTransport_Ancillary_Thumbnail{
			ThumbnailWidth:  proto.Uint32(width),
			ThumbnailHeight: proto.Uint32(height),
		},
	}
	transport := &waMediaTransport.WAMediaTransport{Integral: integral, Ancillary: anc}

	switch kind {
	case "image":
		msg := &waConsumerApplication.ConsumerApplication_ImageMessage{Caption: emptyCapt}
		if caption != "" {
			msg.Caption = capt
		}
		if err := msg.Set(&waMediaTransport.ImageTransport{
			Integral:  &waMediaTransport.ImageTransport_Integral{Transport: transport},
			Ancillary: &waMediaTransport.ImageTransport_Ancillary{Width: proto.Uint32(width), Height: proto.Uint32(height)},
		}); err != nil {
			return nil, err
		}
		return &waConsumerApplication.ConsumerApplication_Content_ImageMessage{ImageMessage: msg}, nil

	case "video":
		msg := &waConsumerApplication.ConsumerApplication_VideoMessage{Caption: emptyCapt}
		if caption != "" {
			msg.Caption = capt
		}
		if err := msg.Set(&waMediaTransport.VideoTransport{
			Integral: &waMediaTransport.VideoTransport_Integral{Transport: transport},
			Ancillary: &waMediaTransport.VideoTransport_Ancillary{
				Width: proto.Uint32(0), Height: proto.Uint32(0),
				Caption: emptyCapt, IsHd: proto.Bool(false),
			},
		}); err != nil {
			return nil, err
		}
		return &waConsumerApplication.ConsumerApplication_Content_VideoMessage{VideoMessage: msg}, nil

	case "audio":
		msg := &waConsumerApplication.ConsumerApplication_AudioMessage{PTT: proto.Bool(false)}
		if err := msg.Set(&waMediaTransport.AudioTransport{
			Integral:  &waMediaTransport.AudioTransport_Integral{Transport: transport},
			Ancillary: &waMediaTransport.AudioTransport_Ancillary{Seconds: proto.Uint32(0)},
		}); err != nil {
			return nil, err
		}
		return &waConsumerApplication.ConsumerApplication_Content_AudioMessage{AudioMessage: msg}, nil

	default: // file
		msg := &waConsumerApplication.ConsumerApplication_DocumentMessage{FileName: &filename}
		if err := msg.Set(&waMediaTransport.DocumentTransport{
			Integral:  &waMediaTransport.DocumentTransport_Integral{Transport: transport},
			Ancillary: &waMediaTransport.DocumentTransport_Ancillary{},
		}); err != nil {
			return nil, err
		}
		capt = capt
		return &waConsumerApplication.ConsumerApplication_Content_DocumentMessage{DocumentMessage: msg}, nil
	}
}

// sendMedia 上传并发送媒体文件
func (a *App) sendMedia(fbid int64, filePath, kind, caption, mediaURL string) error {
	a.mu.RLock()
	e2ee := a.e2ee
	a.mu.RUnlock()
	if e2ee == nil {
		return fmt.Errorf("E2EE 通道未就绪")
	}

	data, err := os.ReadFile(filePath)
	if err != nil {
		return fmt.Errorf("读取文件失败: %w", err)
	}
	if len(data) > 50*1024*1024 {
		return fmt.Errorf("文件超过 50MB 限制（当前 %.1fMB）", float64(len(data))/1048576)
	}

	var mediaType whatsmeow.MediaType
	switch kind {
	case "image":
		mediaType = whatsmeow.MediaImage
	case "video":
		mediaType = whatsmeow.MediaVideo
	case "audio":
		mediaType = whatsmeow.MediaAudio
	default:
		mediaType = whatsmeow.MediaDocument
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	uploaded, err := e2ee.Upload(ctx, data, mediaType)
	if err != nil {
		return fmt.Errorf("上传失败: %w", err)
	}
	fmt.Printf("[媒体] 上传完成 kind=%s 大小=%dKB sha256=%x\n", kind, len(data)/1024, uploaded.FileSHA256[:4])

	mime := detectMime(data, "")
	filename := filepathBase(filePath)

	// 视频需要缩略图（否则对方显示空白）
	var thumbResp *whatsmeow.UploadResponse
	if kind == "video" {
		if thumb, err := makeVideoThumb(filePath); err != nil {
			fmt.Printf("[媒体] 视频缩略图生成失败（可能影响显示）: %v\n", err)
		} else if up, err := e2ee.Upload(ctx, thumb, whatsmeow.MediaImage); err != nil {
			fmt.Printf("[媒体] 视频缩略图上传失败: %v\n", err)
		} else {
			thumbResp = &up
			fmt.Printf("[媒体] 视频缩略图已上传 %dKB\n", len(thumb)/1024)
		}
	}

	content, err := buildMediaContent(kind, filename, caption, data, uploaded, mime, thumbResp)
	if err != nil {
		return fmt.Errorf("构造消息失败: %w", err)
	}

	consumerMsg := &waConsumerApplication.ConsumerApplication{
		Payload: &waConsumerApplication.ConsumerApplication_Payload{
			Payload: &waConsumerApplication.ConsumerApplication_Payload_Content{
				Content: &waConsumerApplication.ConsumerApplication_Content{Content: content},
			},
		},
	}

	jid := wmtypes.NewJID(strconv.FormatInt(fbid, 10), wmtypes.MessengerServer)
	otid := methods.GenerateEpochID()
	const webStanzaIDPlatformBits = 0x1f << 17
	msgID := strconv.FormatInt(otid&^webStanzaIDPlatformBits, 10)

	if _, err := e2ee.SendFBMessage(ctx, jid, consumerMsg, nil,
		whatsmeow.SendRequestExtra{ID: msgID}); err != nil {
		return fmt.Errorf("发送失败: %w", err)
	}

	a.mu.Lock()
	if a.msgsByThread == nil {
		a.msgsByThread = map[int64][]ChatMsg{}
	}
	label := map[string]string{"image": "[图片]", "video": "[视频]", "audio": "[语音]", "file": "[文件]"}[kind]
	if caption != "" {
		label += " " + caption
	}
	a.msgsByThread[fbid] = append(a.msgsByThread[fbid], ChatMsg{
		ID: msgID, Out: true, Text: label, Date: time.Now().Unix(),
		Kind: kind, URL: mediaURL,
	})
	a.msgSeq++
	a.touchThreadLocked(strconv.FormatInt(fbid, 10), label)
	a.mu.Unlock()
	return nil
}

// makeVideoThumb 用 ffmpeg 抽第一帧并缩放到 400px
func makeVideoThumb(path string) ([]byte, error) {
	out := path + ".thumb.jpg"
	cmd := exec.Command("ffmpeg", "-y", "-i", path,
		"-frames:v", "1",
		"-vf", "scale='if(gt(iw,ih),min(400,iw),-2)':'if(gt(iw,ih),-2,min(400,ih))'",
		"-q:v", "5", out)
	if err := cmd.Run(); err != nil {
		return nil, err
	}
	defer os.Remove(out)
	return os.ReadFile(out)
}

func filepathBase(p string) string {
	parts := strings.Split(p, "/")
	return parts[len(parts)-1]
}

func (a *App) sendMediaHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key     int64  `json:"key"`
		Path    string `json:"path"`
		Kind    string `json:"kind"`
		Caption string `json:"caption"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}
	if req.Key == 0 {
		a.mu.RLock()
		req.Key = a.curKey
		a.mu.RUnlock()
	}
	if req.Path == "" {
		writeErr(w, "缺少文件路径")
		return
	}
	if req.Kind == "" {
		req.Kind = "image"
	}
	if err := a.sendMedia(req.Key, req.Path, req.Kind, req.Caption, ""); err != nil {
		writeErr(w, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

func (a *App) sendHandler(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key     int64  `json:"key"`
		Text    string `json:"text"`
		ReplyTo string `json:"replyTo"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, err.Error())
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		writeErr(w, "消息不能为空")
		return
	}
	if req.Key == 0 {
		a.mu.RLock()
		req.Key = a.curKey
		a.mu.RUnlock()
	}

	a.mu.RLock()
	client := a.client
	a.mu.RUnlock()
	if client == nil {
		writeErr(w, "尚未就绪")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	// 优先走 E2EE 加密通道（私聊现在都是 E2EE，普通通道发不进去）
	a.mu.RLock()
	e2ee := a.e2ee
	a.mu.RUnlock()
	if e2ee != nil {
		jid := wmtypes.NewJID(strconv.FormatInt(req.Key, 10), wmtypes.MessengerServer)
		consumerMsg := &waConsumerApplication.ConsumerApplication{
			Payload: &waConsumerApplication.ConsumerApplication_Payload{
				Payload: &waConsumerApplication.ConsumerApplication_Payload_Content{
					Content: &waConsumerApplication.ConsumerApplication_Content{
						Content: &waConsumerApplication.ConsumerApplication_Content_MessageText{
							MessageText: &waCommon.MessageText{Text: proto.String(req.Text)},
						},
					},
				},
			},
		}
		// 与 connector 一致：otid 用 GenerateEpochID，ID 需清掉平台位
		otid := methods.GenerateEpochID()
		const webStanzaIDPlatformBits = 0x1f << 17
		msgID := strconv.FormatInt(otid&^webStanzaIDPlatformBits, 10)
		var meta *waMsgApplication.MessageApplication_Metadata
		if req.ReplyTo != "" {
			meta = &waMsgApplication.MessageApplication_Metadata{
				QuotedMessage: &waMsgApplication.MessageApplication_Metadata_QuotedMessage{
					StanzaID: proto.String(req.ReplyTo),
				},
			}
		}
		done := make(chan error, 1)
		go func() {
			resp, err := e2ee.SendFBMessage(context.Background(), jid, consumerMsg, meta,
				whatsmeow.SendRequestExtra{ID: msgID})
			if err == nil {
				fmt.Printf("[发送] 目标=%s ServerID=%q Timestamp=%v 本地ID=%s\n",
					jid.String(), resp.ServerID, resp.Timestamp, msgID)
			}
			done <- err
		}()

		var sendErr error
		select {
		case sendErr = <-done:
		case <-time.After(25 * time.Second):
			writeErr(w, "E2EE 发送超时（25s）：对方可能不在线，或 Signal 会话建立失败")
			return
		}
		if sendErr != nil {
			writeErr(w, "E2EE 发送失败: "+sendErr.Error())
			return
		}

		a.mu.Lock()
		if a.msgsByThread == nil {
			a.msgsByThread = map[int64][]ChatMsg{}
		}
		quoteText := ""
		if req.ReplyTo != "" {
			for _, old := range a.msgsByThread[req.Key] {
				if old.ServerID == req.ReplyTo || old.ID == req.ReplyTo {
					quoteText = old.Text
					break
				}
			}
		}
		a.msgsByThread[req.Key] = append(a.msgsByThread[req.Key], ChatMsg{
			ID: strconv.FormatInt(time.Now().UnixMilli(), 10), Out: true,
			Text: req.Text, Date: time.Now().Unix(), Quote: quoteText,
		})
		a.msgSeq++
		a.touchThreadLocked(strconv.FormatInt(req.Key, 10), req.Text)
		a.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"ok":true,"via":"e2ee"}`))
		return
	}

	_ = client.WaitUntilCanSendMessages(ctx, 15*time.Second)

	task := &socket.SendMessageTask{
		ThreadId:         req.Key,
		Otid:             time.Now().UnixMilli(),
		Source:           table.MESSENGER_INBOX_IN_THREAD,
		InitiatingSource: table.FACEBOOK_INBOX,
		SendType:         table.TEXT,
		SyncGroup:        1,
		Text:             req.Text,
	}

	if _, err := client.ExecuteTasks(ctx, task); err != nil {
		writeErr(w, "发送失败: "+err.Error())
		return
	}

	a.mu.Lock()
	if a.msgsByThread == nil {
		a.msgsByThread = map[int64][]ChatMsg{}
	}
	a.msgsByThread[req.Key] = append(a.msgsByThread[req.Key], ChatMsg{
		ID: strconv.FormatInt(time.Now().UnixMilli(), 10), Out: true,
		Text: req.Text, Date: time.Now().Unix(),
	})
	a.msgSeq++
	a.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

// uploadHandler 接收浏览器上传的文件，保存后直接发送
func (a *App) uploadHandler(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseMultipartForm(60 << 20); err != nil {
		writeErr(w, "解析上传失败: "+err.Error())
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		writeErr(w, "读取文件失败: "+err.Error())
		return
	}
	defer file.Close()

	keyStr := r.FormValue("key")
	kind := r.FormValue("kind")
	caption := r.FormValue("caption")
	fbid, _ := strconv.ParseInt(keyStr, 10, 64)
	if fbid == 0 {
		writeErr(w, "缺少会话 ID")
		return
	}
	if kind == "" {
		kind = "file"
	}

	_ = os.MkdirAll("media", 0o755)
	safeName := strings.ReplaceAll(header.Filename, "/", "_")
	name := time.Now().Format("20060102-150405") + "-" + safeName
	path := "media/" + name
	dst, err := os.Create(path)
	if err != nil {
		writeErr(w, "保存文件失败: "+err.Error())
		return
	}
	if _, err := io.Copy(dst, file); err != nil {
		dst.Close()
		writeErr(w, "写入文件失败: "+err.Error())
		return
	}
	dst.Close()

	mediaURL := "/media/" + name
	if err := a.sendMedia(fbid, path, kind, caption, mediaURL); err != nil {
		writeErr(w, err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"ok": true, "url": mediaURL, "kind": kind})
}

// msgKey 构造消息键
func msgKey(remoteJID, msgID string, fromMe bool) *waCommon.MessageKey {
	return &waCommon.MessageKey{
		RemoteJID: proto.String(remoteJID),
		FromMe:    proto.Bool(fromMe),
		ID:        proto.String(msgID),
	}
}

// wrapContent 把 Content 包成完整的 ConsumerApplication
func wrapContent(content waConsumerApplication.ConsumerApplication_Content_Content) *waConsumerApplication.ConsumerApplication {
	return &waConsumerApplication.ConsumerApplication{
		Payload: &waConsumerApplication.ConsumerApplication_Payload{
			Payload: &waConsumerApplication.ConsumerApplication_Payload_Content{
				Content: &waConsumerApplication.ConsumerApplication_Content{Content: content},
			},
		},
	}
}

type MsgRefReq struct {
	Key    int64  `json:"key"`
	MsgID  string `json:"msgId"`
	FromMe bool   `json:"fromMe"`
	Text   string `json:"text"`
}

func (a *App) parseMsgRef(r *http.Request) (MsgRefReq, int64, error) {
	var req MsgRefReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		return req, 0, err
	}
	if req.Key == 0 {
		a.mu.RLock()
		req.Key = a.curKey
		a.mu.RUnlock()
	}
	if req.MsgID == "" {
		return req, 0, fmt.Errorf("缺少消息 ID（需要 serverId，只能对已收到的消息操作）")
	}
	return req, req.Key, nil
}

func (a *App) sendAppMsg(fbid int64, consumerMsg *waConsumerApplication.ConsumerApplication) error {
	a.mu.RLock()
	e2ee := a.e2ee
	a.mu.RUnlock()
	if e2ee == nil {
		return fmt.Errorf("E2EE 未就绪")
	}
	jid := wmtypes.NewJID(strconv.FormatInt(fbid, 10), wmtypes.MessengerServer)
	otid := methods.GenerateEpochID()
	const bits = 0x1f << 17
	msgID := strconv.FormatInt(otid&^bits, 10)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := e2ee.SendFBMessage(ctx, jid, consumerMsg, nil, whatsmeow.SendRequestExtra{ID: msgID})
	return err
}

// reactHandler 表情反应
func (a *App) reactHandler(w http.ResponseWriter, r *http.Request) {
	req, fbid, err := a.parseMsgRef(r)
	if err != nil {
		writeErr(w, err.Error())
		return
	}
	if req.Text == "" {
		req.Text = "👍"
	}
	jid := wmtypes.NewJID(strconv.FormatInt(fbid, 10), wmtypes.MessengerServer)
	msg := wrapContent(&waConsumerApplication.ConsumerApplication_Content_ReactionMessage{
		ReactionMessage: &waConsumerApplication.ConsumerApplication_ReactionMessage{
			Key:               msgKey(jid.String(), req.MsgID, req.FromMe),
			Text:              proto.String(req.Text),
			SenderTimestampMS: proto.Int64(time.Now().UnixMilli()),
		},
	})
	if err := a.sendAppMsg(fbid, msg); err != nil {
		writeErr(w, "反应发送失败: "+err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

// editHandler 编辑消息
func (a *App) editHandler(w http.ResponseWriter, r *http.Request) {
	req, fbid, err := a.parseMsgRef(r)
	if err != nil {
		writeErr(w, err.Error())
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		writeErr(w, "新内容不能为空")
		return
	}
	jid := wmtypes.NewJID(strconv.FormatInt(fbid, 10), wmtypes.MessengerServer)
	msg := wrapContent(&waConsumerApplication.ConsumerApplication_Content_EditMessage{
		EditMessage: &waConsumerApplication.ConsumerApplication_EditMessage{
			Key:         msgKey(jid.String(), req.MsgID, req.FromMe),
			Message:     &waCommon.MessageText{Text: proto.String(req.Text)},
			TimestampMS: proto.Int64(time.Now().UnixMilli()),
		},
	})
	if err := a.sendAppMsg(fbid, msg); err != nil {
		writeErr(w, "编辑失败: "+err.Error())
		return
	}

	a.mu.Lock()
	list := a.msgsByThread[fbid]
	for i := range list {
		if list[i].ID == req.MsgID || list[i].ServerID == req.MsgID {
			list[i].Text = req.Text
			break
		}
	}
	a.msgSeq++
	a.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"ok":true}`))
}

// unsendHandler 撤回消息
func (a *App) unsendHandler(w http.ResponseWriter, r *http.Request) {
	req, fbid, err := a.parseMsgRef(r)
	if err != nil {
		writeErr(w, err.Error())
		return
	}
	jid := wmtypes.NewJID(strconv.FormatInt(fbid, 10), wmtypes.MessengerServer)
	msg := &waConsumerApplication.ConsumerApplication{
		Payload: &waConsumerApplication.ConsumerApplication_Payload{
			Payload: &waConsumerApplication.ConsumerApplication_Payload_ApplicationData{
				ApplicationData: &waConsumerApplication.ConsumerApplication_ApplicationData{
					ApplicationContent: &waConsumerApplication.ConsumerApplication_ApplicationData_Revoke{
						Revoke: &waConsumerApplication.ConsumerApplication_RevokeMessage{
							Key: msgKey(jid.String(), req.MsgID, req.FromMe),
						},
					},
				},
			},
		},
	}
	if err := a.sendAppMsg(fbid, msg); err != nil {
		writeErr(w, "撤回失败: "+err.Error())
		return
	}

	// 本地也移除这条消息
	a.mu.Lock()
	list := a.msgsByThread[fbid]
	for i := range list {
		if list[i].ID == req.MsgID || list[i].ServerID == req.MsgID {
			a.msgsByThread[fbid] = append(list[:i], list[i+1:]...)
			break
		}
	}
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

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

const pageHTML = `<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Messenger 对话</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font:15px/1.55 -apple-system,"PingFang SC",sans-serif;background:#f0f2f5;color:#111;
height:100vh;display:flex;align-items:center;justify-content:center;padding:16px}
.app{background:#fff;border-radius:14px;width:100%;max-width:900px;height:min(90vh,820px);
display:flex;overflow:hidden;box-shadow:0 8px 28px rgba(0,0,0,.08);border:1px solid #e6e8eb}
.side{width:300px;border-right:1px solid #f0f0f0;display:flex;flex-direction:column;background:#fff}
.side-head{padding:14px 16px;border-bottom:1px solid #f2f4f6;display:flex;align-items:center;gap:8px}
.side-head h1{font-size:15px;font-weight:600;flex:1}
.side-head button{border:none;background:none;color:#0866ff;font-size:13px;cursor:pointer}
.newchat{display:flex;gap:6px;padding:8px 12px;border-bottom:1px solid #f2f4f6}
.newchat input{flex:1;padding:7px 10px;border:1px solid #e5e5e5;border-radius:8px;font-size:12px}
.newchat button{padding:0 12px;border:none;border-radius:8px;background:#e7f0fe;color:#0866ff;font-size:12px;cursor:pointer}
.list{flex:1;overflow-y:auto}
.item{padding:10px 14px;border-bottom:1px solid #f7f7f7;cursor:pointer}
.item:hover{background:#fafafa}
.item.on{background:#eaf2ff}
.item .t{font-size:14px;font-weight:500;margin-bottom:2px}
.item .s{font-size:12px;color:#8e8e8e;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.item .k{font-size:11px;color:#b0b0b0;margin-left:6px}
.main{flex:1;display:flex;flex-direction:column;min-width:0}
.head{padding:14px 16px;border-bottom:1px solid #f2f4f6;display:flex;align-items:center;gap:10px}
.head h2{font-size:15px;font-weight:600;flex:1}
.dot{width:8px;height:8px;border-radius:50%;background:#31a24c}
.dot.warn{background:#e8b33c}
.dot.bad{background:#f0616d}
.msgs{flex:1;overflow-y:auto;padding:16px 14px;background:#f7f9fb;display:flex;flex-direction:column;gap:8px}
.bubble{max-width:72%;padding:8px 12px;border-radius:16px;font-size:14px;word-break:break-word;white-space:pre-wrap}
.bubble.in{background:#fff;border:1px solid #ececec;align-self:flex-start;border-bottom-left-radius:4px}
.bubble.out{background:#0866ff;color:#fff;align-self:flex-end;border-bottom-right-radius:4px}
.time{font-size:10.5px;opacity:.75;margin-top:3px;display:flex;align-items:center;gap:2px;justify-content:flex-end}
.bubble.in .time{justify-content:flex-start}
.empty{color:#9aa4ae;font-size:13px;text-align:center;margin:auto;padding:20px}
.compose{display:flex;gap:8px;padding:10px 12px;border-top:1px solid #f0f0f0}
.compose input{flex:1;padding:10px 14px;border:1px solid #e5e5e5;border-radius:20px;font-size:14px}
.compose button{padding:0 20px;border:none;border-radius:20px;background:#0866ff;color:#fff;font-size:14px;cursor:pointer}
.compose button:disabled{background:#b9d3e8}
.compose .attach{width:34px;height:34px;border-radius:50%;background:#eef2f7;color:#0866ff;
font-size:20px;line-height:1;display:flex;align-items:center;justify-content:center;padding:0}
.bubble img,.bubble video{max-width:100%;border-radius:10px;display:block;margin-top:4px}
.bubble audio{width:220px;margin-top:4px}
.bubble{position:relative}
.acts{position:absolute;top:-10px;right:4px;display:none;gap:2px;background:#fff;border:1px solid #e8e8e8;
border-radius:12px;padding:2px 4px;box-shadow:0 2px 6px rgba(0,0,0,.08)}
.bubble:hover .acts{display:flex}
.acts button{border:none;background:none;font-size:13px;cursor:pointer;padding:2px 4px;line-height:1}
.quote{border-left:3px solid #0866ff;padding:2px 8px;margin-bottom:4px;font-size:12px;opacity:.75;
background:rgba(0,0,0,.04);border-radius:4px;max-width:100%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.replybar{display:none;padding:6px 12px;background:#f0f4fa;border-top:1px solid #e2e8f0;font-size:12px;
color:#5a6672;align-items:center;gap:8px}
.replybar.on{display:flex}
.replybar .txt{flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.replybar button{border:none;background:none;color:#8a94a0;cursor:pointer;font-size:14px}
.login{flex:1;display:flex;align-items:center;justify-content:center;padding:24px;overflow-y:auto}
.loginbox{width:100%;max-width:420px}
.loginbox h3{font-size:15px;margin-bottom:6px}
.loginbox .sub{font-size:12px;color:#8e8e8e;margin-bottom:16px;line-height:1.6}
.f{margin-bottom:10px}
.f label{display:block;font-size:12px;color:#666;margin-bottom:4px}
.f input,.f select,.f textarea{width:100%;padding:9px 12px;border:1px solid #e0e0e0;border-radius:8px;font-size:13px;
font-family:ui-monospace,Menlo,monospace}
.f textarea{resize:vertical;line-height:1.5}
.f input::placeholder{color:#c0c0c0}
.loginbox button{width:100%;padding:11px;border:none;border-radius:10px;background:#0866ff;color:#fff;
font-size:14px;cursor:pointer;margin-top:6px}
.loginbox button:disabled{background:#b9d3e8}
.tabs{display:flex;gap:6px;margin-bottom:14px}
.tab{flex:1;padding:8px;border:1px solid #e0e0e0;border-radius:8px;background:#fff;font-size:13px;
cursor:pointer;color:#444}
.tab.on{background:#0866ff;color:#fff;border-color:#0866ff}
.stepbox{margin-top:12px;padding:12px;background:#f6f8fb;border-radius:10px}
.errbox{margin:auto;max-width:460px;padding:24px;text-align:center}
.errbox .ico{font-size:32px;margin-bottom:12px}
.errbox .ttl{font-size:15px;font-weight:600;color:#ed4956;margin-bottom:10px}
.errbox .msg{font-size:13px;line-height:1.7;color:#666;text-align:left;background:#fff5f5;
border:1px solid #ffe0e0;border-radius:10px;padding:14px 16px}
.errbox .retry{margin-top:14px;padding:9px 18px;border:none;border-radius:9px;background:#0866ff;color:#fff;font-size:13px;cursor:pointer}
.acct{border:none;background:#eef2f7;color:#0866ff;font-size:12px;padding:5px 10px;border-radius:8px;cursor:pointer}
.brand-btn{cursor:pointer;user-select:none;display:flex;align-items:center;gap:4px}
.brand-btn:hover{color:#0866ff}
.brand-btn .caret{font-size:10px;color:#9aa4ae}
.acct-menu{position:absolute;top:54px;left:12px;background:#fff;border:1px solid #e8e8e8;border-radius:10px;
box-shadow:0 6px 20px rgba(0,0,0,.1);min-width:200px;z-index:20;overflow:hidden}
.acct-menu .it{padding:9px 14px;font-size:13px;cursor:pointer;border-bottom:1px solid #f5f5f5}
.acct-menu .it:hover{background:#f7f9fc}
.acct-menu .it.on{background:#eaf2ff;color:#0866ff}
.acct-menu .it.danger{color:#ed4956}
.saved{margin-bottom:16px}
.saved .row{display:flex;align-items:center;gap:8px;padding:9px 12px;border:1px solid #e6e8eb;
border-radius:9px;margin-bottom:6px;cursor:pointer;font-size:13px}
.saved .row:hover{background:#f7f9fc}
.saved .row .id{flex:1;font-family:ui-monospace,monospace;font-size:12px;color:#666}
.hidden{display:none!important}
</style></head><body>
<div class="app">
  <div class="side">
    <div class="side-head">
      <h1 id="brand" class="brand-btn" onclick="toggleAcctMenu()">Messenger <span class="caret">▾</span></h1>
      <button onclick="refresh()">刷新</button>
    </div>
    <div class="newchat">
      <input id="newInput" placeholder="粘贴主页链接或数字ID" onkeydown="if(event.key==='Enter')addChat()">
      <button onclick="addChat()">添加</button>
    </div>
    <div id="list" class="list"><div class="empty">未连接</div></div>
  </div>
  <div class="main">
    <div class="head">
      <div id="dot" class="dot warn"></div>
      <h2 id="title">未连接</h2>
    </div>
    <div id="acctMenu" class="acct-menu hidden"></div>

    <div id="loginPane" class="login">
      <div class="loginbox">
        <h3>连接 Facebook / Messenger</h3>
        <div id="savedBox" class="saved hidden">
          <div class="sub" style="margin-bottom:8px">已登录的账号，点击直接进入</div>
          <div id="savedList"></div>
        </div>
        <div class="tabs">
          <button id="tabCookieBtn" class="tab on" onclick="switchTab('cookie')">Cookies</button>
          <button id="tabAccountBtn" class="tab" onclick="switchTab('account')">账号密码</button>
        </div>
        <div id="tabCookie">
        <div class="f">
          <label>整串粘贴（推荐，自动识别所有 cookie）</label>
          <textarea id="c_all" rows="3" placeholder="c_user=10001234; xs=35%3A...; datr=...; sb=...; fr=..." oninput="applyCookieString()"></textarea>
          <div id="c_detected" class="sub" style="margin-top:4px"></div>
        </div>
        <div class="sub">或者逐个填：必填 xs / c_user / datr；补上 sb / fr 可提高稳定性。</div>
        <div class="f"><label>xs（会话，必需）</label><input id="c_xs" placeholder="35%3A..."></div>
        <div class="f"><label>c_user（账号ID，必需）</label><input id="c_cuser" placeholder="100012345678"></div>
        <div class="f"><label>datr（设备指纹，必需）</label><input id="c_datr" placeholder="4R0Sa-..."></div>
        <div class="f"><label>sb（可选）</label><input id="c_sb" placeholder=""></div>
        <div class="f"><label>fr（可选）</label><input id="c_fr" placeholder=""></div>
        <div class="f"><label>代理</label><input id="c_proxy" value="http://127.0.0.1:10808"></div>
        <div class="f"><label>平台</label>
          <select id="c_platform">
            <option value="facebook">Facebook</option>
            <option value="messenger">Messenger</option>
          </select>
        </div>
        <button id="connBtn" onclick="doConnect()">连接</button>
        </div>

        <div id="tabAccount" class="hidden">
          <div class="sub">用账号密码直接登录（走 Messenger Lite 协议）。<br>
          可能要求输入验证码或二次验证，按提示继续即可。<br>
          <span style="color:#0866ff">登录成功后会自动接管当前会话，原账号会断开。</span></div>
          <div class="f"><label>账号（邮箱 / 手机号）</label><input id="a_user" placeholder="name@example.com"></div>
          <div class="f"><label>密码</label><input id="a_pass" type="password" placeholder=""></div>
          <div class="f"><label>平台</label>
            <select id="a_platform">
              <option value="messenger">Messenger（messenger.com）</option>
              <option value="facebook">Facebook（facebook.com）</option>
            </select>
          </div>
          <div class="f"><label>代理（可选）</label><input id="a_proxy" value="http://127.0.0.1:10808"></div>
          <button id="loginBtn" onclick="loginAccount()">登录</button>

          <div id="stepBox" class="stepbox hidden">
            <div class="sub" id="stepMsg" style="margin-bottom:8px"></div>
            <div class="f">
              <input id="stepValue" placeholder="输入验证码">
              <select id="stepSelect" class="hidden"></select>
            </div>
            <button onclick="submitStep()">提交</button>
          </div>
        </div>
      </div>
    </div>

    <div id="errPane" class="hidden" style="flex:1;display:flex">
      <div class="errbox"><div class="ico">⚠️</div>
        <div class="ttl">连接失败</div>
        <div class="msg" id="errMsg"></div>
        <button class="retry" onclick="resetToLogin()">重新登录</button>
      </div>
    </div>

    <div id="msgs" class="msgs hidden"><div class="empty">请在左侧选择一个对话</div></div>
    <div id="replyBar" class="replybar">
      <span id="replyTxt" class="txt"></span>
      <button onclick="cancelReply()">✕</button>
    </div>
    <div id="composeBar" class="compose hidden">
      <button id="attachBtn" class="attach" onclick="pickFile()" title="发送图片/视频/音频/文件">+</button>
      <button id="readBtn" class="attach" onclick="markRead()" title="标记已读（告诉对方你看了）">✓</button>
      <button id="autoReadBtn" class="attach" onclick="toggleAutoRead()" title="自动已读开关">👁</button>
      <input type="file" id="fileInput" class="hidden" accept="image/*,video/*,audio/*" onchange="uploadFile()">
      <input id="text" placeholder="输入消息…" onkeydown="if(event.key==='Enter')send()">
      <button id="sendBtn" onclick="send()">发送</button>
    </div>
  </div>
</div>
<script>
let stage='',lastSeq=-1,curKey=0,replyTarget=null;
const $=id=>document.getElementById(id);

async function poll(){
  try{
    const s=await (await fetch('/api/state')).json();
    $('brand').textContent = s.platform==='messenger' ? 'Messenger' : 'Facebook';
    if(s.stage!==stage){stage=s.stage;renderStage(s);}
    paintList(s);
    if(typeof s.autoRead==='boolean' && s.autoRead!==autoreadOn){autoreadOn=s.autoRead;renderAutoRead();}
    if(s.msgSeq!==lastSeq){lastSeq=s.msgSeq;paintMsgs(s.messages);}
    if(s.curKey&&s.curKey!==curKey){curKey=s.curKey;}
    if(s.curTitle && $('title').textContent!==s.curTitle && s.stage==='ready'){$('title').textContent=s.curTitle;}
  }catch(e){}
}
function renderStage(s){
  const ready=s.stage==='ready';
  // 已退出登录 => 一定显示登录页
  if(s.stage==='need_login'){
    $('dot').className='dot warn';
    $('loginPane').classList.remove('hidden');
    $('errPane').classList.add('hidden');
    $('msgs').classList.add('hidden');
    $('composeBar').classList.add('hidden');
    $('title').textContent='未连接';
    loadAccounts();
    return;
  }
  $('dot').className='dot '+(ready?'':'warn')+(s.stage==='error'?' bad':'');
  const showLogin = !ready && s.stage!=='connecting' && s.stage!=='error';
  $('loginPane').classList.toggle('hidden',!showLogin);
  $('errPane').classList.toggle('hidden',s.stage!=='error');
  $('msgs').classList.toggle('hidden',!ready);
  $('composeBar').classList.toggle('hidden',!ready);
  if(s.stage==='error'){
    $('title').textContent='连接失败';
    $('errMsg').textContent=s.error||'';
  }else if(ready){
    $('title').textContent=s.curTitle||'选择左侧会话';
  }else if(s.stage==='connecting'){
    $('title').textContent='连接中…';
    $('msgs').classList.remove('hidden');
    $('msgs').innerHTML='<div class="empty">正在连接，请稍候…</div>';
  }
}
function paintList(s){
  const box=$('list');
  const list=s.threads||[];
  if(!list.length){box.innerHTML='<div class="empty">'+(s.stage==='ready'?'暂无会话':'未连接')+'</div>';return;}
  const sig=list.length+'-'+s.curKey;
  if(box.dataset.sig===sig)return;
  box.dataset.sig=sig;
  box.innerHTML=list.map(t=>
    '<div class="item'+(t.key===s.curKey?' on':'')+'" onclick="openChat('+t.key+')">'+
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
    let media='';
    if(m.url){
      if(m.kind==='image'){media='<img src="'+m.url+'" loading="lazy">';}
      else if(m.kind==='video'){media='<video src="'+m.url+'" controls preload="metadata"></video>';}
      else if(m.kind==='audio'){media='<audio src="'+m.url+'" controls></audio>';}
      else{media='<a href="'+m.url+'" target="_blank" style="color:inherit">'+esc(m.text)+'</a>';}
    }
    const mid=m.serverId||m.id;
    let acts='';
    if(mid){
      acts='<div class="acts">'+
        '<button title="回复" onclick="setReply(\''+mid+'\','+m.out+',\''+esc(m.text).replace(/'/g,"")+'\')">↩</button>'+
        '<button title="赞" onclick="react(\''+mid+'\','+m.out+')">👍</button>'+
        '</div>';
    }
    const quote=m.quote?'<div class="quote">'+esc(m.quote)+'</div>':'';
    let readMark='';
    if(m.out && m.read){
      readMark='<span style="color:#8ab4f8;font-weight:600"> ✓✓</span>';   // 仅已读时显示
    }
    return '<div class="bubble '+(m.out?'out':'in')+'">'+acts+quote+(media||esc(m.text))+
      '<div class="time">'+hh+':'+mm+readMark+'</div></div>';
  }).join('');
  if(atBottom)box.scrollTop=box.scrollHeight;
}
function esc(s){return (s||'').replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));}
function showLogin(){
  stage=''; $('errPane').classList.add('hidden');
  $('loginPane').classList.remove('hidden');
  $('title').textContent='未连接';
}
let loginField='';
let accountList=[];
let allCookies={};   // 解析出的全部 cookie
let autoreadOn=true;

function parseCookieString(raw){
  const out={};
  raw.split(/[;\n]/).forEach(part=>{
    const t=part.trim();
    if(!t) return;
    const i=t.indexOf('=');
    if(i<=0) return;
    out[t.slice(0,i).trim()]=t.slice(i+1).trim();
  });
  return out;
}

function applyCookieString(){
  const raw=$('c_all').value.trim();
  const box=$('c_detected');
  if(!raw){box.textContent='';allCookies={};return;}
  allCookies=parseCookieString(raw);
  if(allCookies.xs) $('c_xs').value=allCookies.xs;
  if(allCookies.c_user) $('c_cuser').value=allCookies.c_user;
  if(allCookies.datr) $('c_datr').value=allCookies.datr;
  if(allCookies.sb) $('c_sb').value=allCookies.sb;
  if(allCookies.fr) $('c_fr').value=allCookies.fr;
  const keys=Object.keys(allCookies);
  const must=['xs','c_user','datr'];
  const missing=must.filter(k=>!allCookies[k]);
  let msg='识别到 '+keys.length+' 个：'+keys.join(', ');
  if(missing.length) msg+='　⚠ 缺少必需字段: '+missing.join(', ');
  box.textContent=msg;
  box.style.color=missing.length?'#ed4956':'#31a24c';
}


function toggleAcctMenu(){
  const m=$('acctMenu');
  m.classList.toggle('hidden');
  if(!m.classList.contains('hidden')){loadAccounts();}
}

async function loadAccounts(){
  try{
    const r=await fetch('/api/accounts');
    accountList=await r.json()||[];
  }catch(e){accountList=[];}

  // 顶部菜单
  const m=$('acctMenu');
  m.innerHTML=accountList.map(a=>{
    const cur=a.current?' on':'';
    return '<div class="it'+cur+'" onclick="switchAccount(\''+a.cuser+'\')">'+esc(a.title)+
      '<div style="font-size:11px;color:#999">'+a.cuser+'</div></div>';
  }).join('')+
  '<div class="it" onclick="addAccount()">＋ 添加账号</div>'+
  '<div class="it danger" onclick="logout()">退出登录</div>';

  // 登录页快捷入口
  const box=$('savedBox');
  if(accountList.length){
    box.classList.remove('hidden');
    $('savedList').innerHTML=accountList.map(a=>
      '<div class="row" onclick="switchAccount(\''+a.cuser+'\')">'+
      '<span>'+esc(a.title)+'</span><span class="id">'+a.cuser+'</span><span>›</span></div>'
    ).join('');
  }else{
    box.classList.add('hidden');
  }
}

function addAccount(){
  $('acctMenu').classList.add('hidden');
  // 显示登录页（当前连接保持，登录成功后自动接管）
  showLogin();
  switchTab('account');
  setTimeout(()=>{const u=$('a_user'); if(u){u.focus();}},200);
}

async function switchAccount(cuser){
  $('acctMenu').classList.add('hidden');
  const r=await fetch('/api/switch',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({cuser})});
  const j=await r.json().catch(()=>({}));
  if(!r.ok){alert(j.error||'切换失败');return;}
  poll();
}

async function resetToLogin(){
  await fetch('/api/logout',{method:'POST'});
  stage='need_login';
  renderStage({stage:'need_login',platform:'messenger'});
}

async function logout(){
  if(!confirm('确定退出当前账号？')){return;}
  $('acctMenu').classList.add('hidden');
  await fetch('/api/logout',{method:'POST'});
  stage='need_login';
  showLogin();
  poll();
}


let lastStepId='';

// 各登录步骤的中文提示
const stepHints={
  'mfa_type':{t:'选择验证方式',h:'选择用哪种方式完成验证（短信 / 邮箱 / 验证器）。选完下一步会告诉你验证码发到哪里。'},
  'choose_contact_point':{t:'选择验证码接收位置',h:'选手机号或邮箱，验证码会发到选中的那个。'},
  'sms':{t:'输入短信验证码',h:'验证码已发送到你绑定的手机号，填在下面。'},
  'otp_code':{t:'输入验证码',h:'检查邮箱或验证器 App 里的 6 位码。'},
  'whatsapp':{t:'输入 WhatsApp 验证码',h:'验证码通过 WhatsApp 发给你了。'},
  'totp':{t:'输入验证器 6 位码',h:'打开验证器 App（Google Authenticator 等），输入当前 6 位数字。注意手机时间要准确。'},
  'captcha':{t:'需要图形验证码',h:'Facebook 要求输入图片里的字符。'},
  'dialog':{t:'需要确认',h:'Facebook 要求确认操作。'},
  'email_password':{t:'输入账号密码',h:''},
  'password':{t:'再次输入密码',h:'Facebook 要求重新验证密码。'},
  'account_selection':{t:'选择要连接的账号',h:''},
};

function switchTab(name){
  const isCookie = name==='cookie';
  $('tabCookie').classList.toggle('hidden', !isCookie);
  $('tabAccount').classList.toggle('hidden', isCookie);
  $('tabCookieBtn').classList.toggle('on', isCookie);
  $('tabAccountBtn').classList.toggle('on', !isCookie);
}

async function loginAccount(){
  const username=$('a_user').value.trim();
  const password=$('a_pass').value;
  const proxy=$('a_proxy').value.trim();
  const platform=$('a_platform').value;
  if(!username||!password){alert('账号和密码必填');return;}

  $('loginBtn').disabled=true;
  $('loginBtn').textContent='登录中…';
  try{
    const r=await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({username,password,proxy,platform})});
    const j=await r.json().catch(()=>({}));
    handleLoginResp(j);
  }finally{
    $('loginBtn').disabled=false;
    $('loginBtn').textContent='登录';
  }
}

async function submitStep(){
  const sel=$('stepSelect');
  const useSelect=!sel.classList.contains('hidden');
  const value=useSelect?sel.value:$('stepValue').value.trim();
  if(!value){alert(useSelect?'请选择一项':'请输入验证码');return;}
  const r=await fetch('/api/login/step',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({field:loginField,value})});
  const j=await r.json().catch(()=>({}));
  handleLoginResp(j);
}

function handleLoginResp(j){
  if(j.ok){
    $('stepBox').classList.add('hidden');
    poll();
    return;
  }
  if(j.needInput){
    $('stepBox').classList.remove('hidden');
    // 用 stepId 的最后一段匹配中文提示
    const sid=(j.stepId||'').split('.').pop();
    const hint=stepHints[sid];
    let retry=j.stepId===lastStepId ? '<br><span style="color:#ed4956">⚠ 验证码可能不正确或已过期，请重新输入</span>' : '';
    lastStepId=j.stepId;
    if(hint){
      $('stepMsg').innerHTML='<b>'+hint.t+'</b>'+(hint.h?'<br><span style="color:#666">'+hint.h+'</span>':'')+retry
        +(j.message?'<br><span style="color:#999;font-size:11px">'+j.message+'</span>':'');
    }else{
      $('stepMsg').textContent=j.message||('需要额外验证（'+sid+'）');
    }
    if(j.fields&&j.fields.length){
      const f=j.fields[0];
      loginField=f.id;
      if(f.type==='select'&&f.options&&f.options.length){
        $('stepValue').classList.add('hidden');
        const sel=$('stepSelect');
        sel.classList.remove('hidden');
        sel.innerHTML=f.options.map(o=>'<option value="'+esc(o.value)+'">'+esc(o.label)+'</option>').join('');
      }else{
        $('stepSelect').classList.add('hidden');
        const inp=$('stepValue');
        inp.classList.remove('hidden');
        inp.placeholder=f.label||'验证码';
        inp.value='';
      }
    }
    return;
  }
  alert(j.error||'登录失败');
}

async function doConnect(){
  const body={
    xs:$('c_xs').value.trim(), cuser:$('c_cuser').value.trim(),
    datr:$('c_datr').value.trim(), sb:$('c_sb').value.trim(),
    fr:$('c_fr').value.trim(), proxy:$('c_proxy').value.trim(),
    platform:$('c_platform').value
  };
  if(!body.xs||!body.cuser||!body.datr){alert('xs / c_user / datr 必填');return;}
  $('connBtn').disabled=true;
  try{
    const r=await fetch('/api/connect',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    const j=await r.json().catch(()=>({}));
    if(!r.ok){alert(j.error||'提交失败');return;}
    $('loginPane').classList.add('hidden');
    $('title').textContent='连接中…';
    stage='connecting';
  }finally{$('connBtn').disabled=false;}
}
async function openChat(key){
  const r=await fetch('/api/open',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({key})});
  const j=await r.json().catch(()=>({}));
  if(!r.ok){alert(j.error||'打开失败');return;}
  $('title').textContent=j.title||'对话';
  lastSeq=-1; poll();
}
function pickFile(){
  if(!curKey){alert('先选一个会话');return;}
  $('fileInput').click();
}

async function uploadFile(){
  const f=$('fileInput').files[0];
  if(!f){return;}
  let kind='file';
  if(f.type.startsWith('image/')){kind='image';}
  else if(f.type.startsWith('video/')){kind='video';}
  else if(f.type.startsWith('audio/')){kind='audio';}

  const fd=new FormData();
  fd.append('file', f);
  fd.append('key', String(curKey));
  fd.append('kind', kind);

  $('attachBtn').disabled=true;
  try{
    const r=await fetch('/api/upload',{method:'POST',body:fd});
    const j=await r.json().catch(()=>({}));
    if(!r.ok){alert(j.error||'上传失败');return;}
    poll();
  }finally{
    $('fileInput').value='';
    $('attachBtn').disabled=false;
  }
}

function setReply(id, fromMe, text){
  replyTarget={id, fromMe, text};
  $('replyTxt').textContent='回复：'+text;
  $('replyBar').classList.add('on');
  $('text').focus();
}

function cancelReply(){
  replyTarget=null;
  $('replyBar').classList.remove('on');
}

async function toggleAutoRead(){
  const cur=autoreadOn?false:true;
  const r=await fetch('/api/settings',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({autoRead:cur})});
  const j=await r.json().catch(()=>({}));
  if(j.ok){autoreadOn=j.autoRead;renderAutoRead();}
}

function renderAutoRead(){
  const b=$('autoReadBtn');
  if(!b) return;
  b.style.color=autoreadOn?'#0866ff':'#b0b8c1';
  b.title=autoreadOn?'自动已读：开（点关闭）':'自动已读：关（点开启）';
}

async function markRead(){
  if(!curKey){return;}
  const r=await fetch('/api/markread',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({key:curKey})});
  const j=await r.json().catch(()=>({}));
  if(!r.ok){alert(j.error||'标记失败');}
}

async function react(id, fromMe){
  if(!curKey){return;}
  const r=await fetch('/api/react',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({key:curKey,msgId:id,fromMe,text:'👍'})});
  const j=await r.json().catch(()=>({}));
  if(!r.ok){alert(j.error||'反应失败');}
}

async function unsend(id){
  if(!confirm('撤回这条消息？')){return;}
  const r=await fetch('/api/unsend',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({key:curKey,msgId:id,fromMe:true})});
  const j=await r.json().catch(()=>({}));
  if(!r.ok){alert(j.error||'撤回失败');}
}

async function send(){
  if(!curKey){alert('先选一个会话');return;}
  const text=$('text').value;
  if(!text.trim())return;
  $('sendBtn').disabled=true;
  try{
    const payload={key:curKey,text};
    if(replyTarget){payload.replyTo=replyTarget.id;}
    const r=await fetch('/api/send',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
    const j=await r.json().catch(()=>({}));
    if(!r.ok){alert(j.error||'发送失败');return;}
    $('text').value='';
    cancelReply();
    poll();
  }finally{$('sendBtn').disabled=false;}
}
async function addChat(){
  const input=$('newInput').value.trim();
  if(!input){return;}
  const r=await fetch('/api/add',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({input})});
  const j=await r.json().catch(()=>({}));
  if(!r.ok){alert(j.error||'添加失败');return;}
  $('newInput').value='';
  $('list').dataset.sig='';
  poll();
  // 直接打开新会话
  setTimeout(()=>openChat(j.fbid),300);
}

async function refresh(){
  await fetch('/api/refresh',{method:'POST'});
  $('list').dataset.sig=''; poll();
}
setInterval(poll,1000); poll();
</script></body></html>`

// extractFBText 尝试从 FBMessage 提取文本
func extractFBText(m *events.FBMessage) string {
	if m == nil || m.Message == nil {
		return ""
	}

	if ca, ok := m.Message.(*waConsumerApplication.ConsumerApplication); ok {
		if content := ca.GetPayload().GetContent().GetContent(); content != nil {
			switch c := content.(type) {
			case *waConsumerApplication.ConsumerApplication_Content_ExtendedTextMessage:
				return c.ExtendedTextMessage.GetText().GetText()
			case *waConsumerApplication.ConsumerApplication_Content_MessageText:
				return c.MessageText.GetText()
			}
		}
	}
	return ""
}
