package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	mt5 "github.com/Redcker/mt5api-go"
)

type accountConfig struct {
	ID       string `json:"id"`
	Server   string `json:"server"`
	Login    uint64 `json:"login"`
	Password string `json:"password"`
	URL      string `json:"url"`
}

type accountState struct {
	cfg    accountConfig
	mu     sync.Mutex
	client *mt5.Client
}

type server struct {
	accounts map[string]*accountState
	commands sync.Map
	apiKey   string
}

const snapshotReconnectAfter = 45 * time.Second

func loadAccounts() (map[string]*accountState, error) {
	raw := os.Getenv("MT5APIGO_ACCOUNTS_JSON")
	if raw == "" {
		raw = os.Getenv("MT5APIGO_ACCOUNTS_FILE")
		if raw == "" {
			return nil, errors.New("MT5APIGO_ACCOUNTS_JSON or MT5APIGO_ACCOUNTS_FILE is required")
		}
		b, err := os.ReadFile(raw)
		if err != nil {
			return nil, err
		}
		raw = string(b)
	}
	var configs []accountConfig
	if err := json.Unmarshal([]byte(raw), &configs); err != nil {
		return nil, fmt.Errorf("invalid account config: %w", err)
	}
	out := make(map[string]*accountState, len(configs))
	for _, cfg := range configs {
		if cfg.ID == "" || cfg.Server == "" || cfg.Login == 0 || cfg.Password == "" || cfg.URL == "" {
			return nil, fmt.Errorf("incomplete account config %q", cfg.ID)
		}
		out[cfg.ID] = &accountState{cfg: cfg}
	}
	return out, nil
}

func (a *accountState) connect(ctx context.Context) (*mt5.Client, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.client != nil {
		return a.client, nil
	}
	c, err := mt5.Connect(ctx, mt5.Config{Server: a.cfg.Server, Login: a.cfg.Login, Password: a.cfg.Password, WebTerminal: mt5.WebTerminalOptions{URL: a.cfg.URL, FallbackToServer: false}})
	if err != nil {
		return nil, err
	}
	a.client = c
	return c, nil
}

func (a *accountState) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.client != nil {
		_ = a.client.Close()
		a.client = nil
	}
}

func (s *server) account(id string) (*accountState, error) {
	a := s.accounts[id]
	if a == nil {
		return nil, fmt.Errorf("account %q not found", id)
	}
	return a, nil
}

func (s *server) listAccounts(w http.ResponseWriter, r *http.Request) {
	rows := make([]map[string]any, 0, len(s.accounts))
	for id, a := range s.accounts {
		rows = append(rows, map[string]any{"id": id, "account_id": id, "login": a.cfg.Login, "server": a.cfg.Server, "source": "mt5_api_go", "status": "running", "state": "running", "desired_state": "running", "name": a.cfg.Server})
	}
	slices.SortFunc(rows, func(a, b map[string]any) int { return strings.Compare(fmt.Sprint(a["id"]), fmt.Sprint(b["id"])) })
	writeJSON(w, 200, map[string]any{"accounts": rows, "source": "mt5_api_go"})
}
func (s *server) auth(w http.ResponseWriter, r *http.Request) bool {
	if s.apiKey != "" && r.Header.Get("X-API-Key") != s.apiKey {
		http.Error(w, `{"detail":"unauthorized"}`, http.StatusUnauthorized)
		return false
	}
	return true
}
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func pathParts(r *http.Request) []string { return strings.Split(strings.Trim(r.URL.Path, "/"), "/") }
func (s *server) getClient(ctx context.Context, id string) (*accountState, *mt5.Client, error) {
	a, err := s.account(id)
	if err != nil {
		return nil, nil, err
	}
	c, err := a.connect(ctx)
	return a, c, err
}

func (s *server) getFreshClient(ctx context.Context, id string) (*accountState, *mt5.Client, error) {
	a, c, err := s.getClient(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	snap := c.Account()
	if snap.Synced && !snap.SnapshotAt.IsZero() && time.Since(snap.SnapshotAt) <= snapshotReconnectAfter {
		return a, c, nil
	}
	// WebTerminal sessions can silently stop delivering account pushes. Reconnect
	// the cached session so a stale balance can never be presented as live.
	a.close()
	c, err = a.connect(ctx)
	return a, c, err
}

func accountInfo(snap mt5.AccountSnapshot) map[string]any {
	profit := snap.Equity - snap.Balance
	return map[string]any{"login": snap.Login, "server": snap.Server, "name": snap.Name, "company": snap.Company, "currency": snap.Currency, "balance": snap.Balance, "credit": snap.Credit, "equity": snap.Equity, "profit": profit, "margin": snap.Margin, "margin_free": snap.FreeMargin, "free_margin": snap.FreeMargin, "trade_allowed": snap.Rights&4 == 0, "trade_expert": true, "available": snap.Synced, "status": map[bool]string{true: "ok", false: "stale"}[snap.Synced], "source": "mt5_api_go"}
}
func positionJSON(p mt5.Position) map[string]any {
	return map[string]any{"ticket": p.Ticket, "symbol": p.Symbol, "side": p.Side, "volume": p.Lots, "lots": p.Lots, "open_price": p.OpenPrice, "price_open": p.OpenPrice, "current_price": p.SnapshotPrice, "price_current": p.SnapshotPrice, "stop_loss": p.SL, "sl": p.SL, "take_profit": p.TP, "tp": p.TP, "profit": p.Profit, "swap": p.Swap, "commission": p.Commission, "comment": p.Comment, "time": p.OpenedMS / 1000, "time_setup_msc": p.OpenedMS}
}
func commandResult(result any) map[string]any {
	idb := make([]byte, 12)
	_, _ = rand.Read(idb)
	id := hex.EncodeToString(idb)
	return map[string]any{"id": id, "command_id": id, "status": "SUCCEEDED", "result": result, "error": ""}
}
func (s *server) storedCommand(result any) map[string]any {
	command := commandResult(result)
	s.commands.Store(command["id"], command)
	return command
}
func (s *server) live(w http.ResponseWriter, r *http.Request, id string) {
	a, c, err := s.getFreshClient(r.Context(), id)
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	snap := c.Account()
	if !snap.Synced {
		writeJSON(w, 503, map[string]any{"detail": "MT5 account is not synchronized", "last_error": snap.Error})
		return
	}
	positions := make([]map[string]any, 0, len(snap.Positions))
	for _, p := range snap.Positions {
		positions = append(positions, positionJSON(p))
	}
	writeJSON(w, 200, map[string]any{"account_id": a.cfg.ID, "positions": positions, "orders": []any{}, "ticks": map[string]any{}, "refreshed_at": snap.SnapshotAt, "age_seconds": time.Since(snap.SnapshotAt).Seconds(), "last_error": snap.Error, "source": "mt5_api_go", "account_info": accountInfo(snap)})
}
func (s *server) health(w http.ResponseWriter, r *http.Request, id string) {
	_, c, err := s.getFreshClient(r.Context(), id)
	if err != nil {
		writeJSON(w, 200, map[string]any{"bridge_alive": false, "terminal_logged_in": false, "error": err.Error()})
		return
	}
	snap := c.Account()
	info := accountInfo(snap)
	writeJSON(w, 200, map[string]any{"bridge_alive": true, "process_alive": true, "terminal_logged_in": snap.Synced, "trade_allowed": true, "trade_expert": true, "account_login": snap.Login, "terminal_process_count": 1, "terminal_maxbars": 10000000, "history_limit_applied": true, "equity": snap.Equity, "balance": snap.Balance, "margin_free": snap.FreeMargin, "server": snap.Server, "name": snap.Name, "company": snap.Company, "currency": snap.Currency, "error": snap.Error, "account_info": info, "health": map[string]any{"account_info": info}})
}
func (s *server) lifecycle(w http.ResponseWriter, r *http.Request, id, action string) {
	a, err := s.account(id)
	if err != nil {
		writeJSON(w, 404, map[string]any{"detail": err.Error()})
		return
	}
	if action == "stop" {
		a.close()
		writeJSON(w, 200, map[string]any{"status": "stopped", "account_id": id, "source": "mt5_api_go"})
		return
	}
	if _, err := a.connect(r.Context()); err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"status": "running", "account_id": id, "source": "mt5_api_go"})
}
func (s *server) login(w http.ResponseWriter, r *http.Request, id string) {
	a, err := s.account(id)
	if err != nil {
		writeJSON(w, 404, map[string]any{"detail": err.Error()})
		return
	}
	a.close()
	if _, err := a.connect(r.Context()); err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"status": "logged_in", "account_id": id, "source": "mt5_api_go"})
}
func (s *server) positions(w http.ResponseWriter, r *http.Request, id string) {
	_, c, err := s.getFreshClient(r.Context(), id)
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	ps, err := c.Positions(r.Context())
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	rows := make([]map[string]any, 0, len(ps))
	for _, p := range ps {
		rows = append(rows, positionJSON(p))
	}
	writeJSON(w, 200, s.storedCommand(map[string]any{"positions": rows, "orders": []any{}}))
}
func (s *server) orders(w http.ResponseWriter, r *http.Request, id string) {
	if _, _, err := s.getClient(r.Context(), id); err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	writeJSON(w, 200, s.storedCommand(map[string]any{"orders": []any{}, "positions": []any{}}))
}
func (s *server) history(w http.ResponseWriter, r *http.Request, id string) {
	_, c, err := s.getFreshClient(r.Context(), id)
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	days := 30
	if raw := r.URL.Query().Get("days"); raw != "" {
		if n, e := strconv.Atoi(raw); e == nil && n > 0 && n <= 3650 {
			days = n
		}
	}
	to := time.Now().UTC()
	from := to.AddDate(0, 0, -days)
	deals, err := c.HistoryDeals(r.Context(), from.Format("2006-01-02"), to.Format("2006-01-02"))
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"history": deals, "deals": deals, "orders": []any{}, "trades": deals, "source": "mt5_api_go"})
}
func (s *server) symbol(w http.ResponseWriter, r *http.Request, id, name string) {
	_, c, err := s.getClient(r.Context(), id)
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	info, err := c.Symbol(r.Context(), name)
	if err != nil {
		writeJSON(w, 404, map[string]any{"detail": err.Error()})
		return
	}
	writeJSON(w, 200, s.storedCommand(map[string]any{"symbol": info}))
}

func (s *server) symbols(w http.ResponseWriter, r *http.Request, id string) {
	_, c, err := s.getFreshClient(r.Context(), id)
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	names, err := c.Symbols(r.Context())
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"symbols": names, "source": "mt5_api_go"})
}
func parseTimeframe(value string) (mt5.Timeframe, error) {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case "M1":
		return mt5.TimeframeM1, nil
	case "M5":
		return mt5.TimeframeM5, nil
	case "M15":
		return mt5.TimeframeM15, nil
	case "M30":
		return mt5.TimeframeM30, nil
	case "H1":
		return mt5.TimeframeH1, nil
	case "H4":
		return mt5.TimeframeH4, nil
	case "D1":
		return mt5.TimeframeD1, nil
	case "W1":
		return mt5.TimeframeW1, nil
	case "MN1":
		return mt5.TimeframeMN1, nil
	default:
		return 0, fmt.Errorf("unsupported timeframe %q", value)
	}
}
func (s *server) candles(w http.ResponseWriter, r *http.Request, id string) {
	_, c, err := s.getFreshClient(r.Context(), id)
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	q := r.URL.Query()
	name := strings.TrimSpace(q.Get("symbol"))
	tf, err := parseTimeframe(q.Get("timeframe"))
	if err != nil || name == "" {
		if err == nil {
			err = errors.New("symbol is required")
		}
		writeJSON(w, 400, map[string]any{"detail": err.Error()})
		return
	}
	from, err := time.Parse(time.RFC3339Nano, q.Get("date_from"))
	if err != nil {
		writeJSON(w, 400, map[string]any{"detail": "date_from must be RFC3339"})
		return
	}
	to, err := time.Parse(time.RFC3339Nano, q.Get("date_to"))
	if err != nil {
		writeJSON(w, 400, map[string]any{"detail": "date_to must be RFC3339"})
		return
	}
	bars, err := c.HistoryBars(r.Context(), name, tf, from.UTC(), to.UTC())
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	rows := make([]map[string]any, 0, len(bars))
	for _, b := range bars {
		rows = append(rows, map[string]any{"open_time": b.Time.UTC().Format(time.RFC3339Nano), "time": b.Time.Unix(), "open": b.Open, "high": b.High, "low": b.Low, "close": b.Close, "tick_volume": b.TickVolume, "volume": b.TickVolume, "real_volume": b.RealVolume, "spread": b.Spread})
	}
	writeJSON(w, 200, map[string]any{"count": len(rows), "candles": rows, "source": "mt5_api_go_native", "symbol": name, "timeframe": strings.ToUpper(q.Get("timeframe")), "date_from": from.UTC(), "date_to": to.UTC()})
}
func (s *server) command(w http.ResponseWriter, r *http.Request, id string) {
	a, c, err := s.getClient(r.Context(), id)
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	_ = a
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	action := strings.ToLower(fmt.Sprint(body["action"]))
	symbol := fmt.Sprint(body["symbol"])
	lots := fmt.Sprint(body["volume"])
	if lots == "<nil>" || lots == "" {
		lots = fmt.Sprint(body["lots"])
	}
	clientID := fmt.Sprint(body["client_order_id"])
	var report mt5.OrderReport
	if action == "buy" || action == "sell" {
		report, err = c.PlaceMarketOrder(r.Context(), mt5.MarketOrderRequest{Symbol: symbol, Side: action, Lots: lots, ClientOrderID: clientID})
	} else {
		err = fmt.Errorf("mt5api-go supports market buy/sell only; action %q is unsupported", action)
	}
	idb := make([]byte, 12)
	_, _ = rand.Read(idb)
	cmdID := hex.EncodeToString(idb)
	result := map[string]any{"id": cmdID, "command_id": cmdID, "status": "SUCCEEDED", "result": map[string]any{"success": err == nil, "order": report.Order, "deal": report.Deal, "retcode": report.Retcode, "status": report.Status, "result_price": report.ResultPrice}, "error": ""}
	if err != nil {
		result["status"] = "FAILED"
		result["error"] = err.Error()
	}
	s.commands.Store(cmdID, result)
	writeJSON(w, 200, result)
}
func (s *server) closePosition(w http.ResponseWriter, r *http.Request, id, ticket string) {
	_, c, err := s.getClient(r.Context(), id)
	if err != nil {
		writeJSON(w, 503, map[string]any{"detail": err.Error()})
		return
	}
	tid, _ := strconv.ParseUint(ticket, 10, 64)
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	lots := fmt.Sprint(body["volume"])
	if lots == "<nil>" {
		lots = ""
	}
	report, e := c.ClosePosition(r.Context(), mt5.CloseRequest{PositionID: tid, Lots: lots, ClientOrderID: fmt.Sprint(body["client_order_id"])})
	cmdID := ticket + "-close"
	result := map[string]any{"id": cmdID, "command_id": cmdID, "status": "SUCCEEDED", "result": map[string]any{"success": e == nil, "order": report.Order, "deal": report.Deal, "retcode": report.Retcode}}
	if e != nil {
		result["status"] = "FAILED"
		result["error"] = e.Error()
	}
	s.commands.Store(cmdID, result)
	writeJSON(w, 200, result)
}
func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !s.auth(w, r) {
		return
	}
	if r.URL.Path == "/health" {
		writeJSON(w, 200, map[string]any{"status": "ok", "service": "mt5api-go", "accounts": len(s.accounts)})
		return
	}
	p := pathParts(r)
	if len(p) >= 4 && p[0] == "v2" && p[1] == "accounts" {
		id := p[2]
		if p[3] == "live" {
			s.live(w, r, id)
			return
		}
		if (p[3] == "start" || p[3] == "stop") && r.Method == "POST" {
			s.lifecycle(w, r, id, p[3])
			return
		}
		if p[3] == "login" && r.Method == "POST" {
			s.login(w, r, id)
			return
		}
		if p[3] == "health" {
			s.health(w, r, id)
			return
		}
		if p[3] == "trades" && r.Method == "POST" {
			s.command(w, r, id)
			return
		}
		if p[3] == "positions" && len(p) == 4 && r.Method == "GET" {
			s.positions(w, r, id)
			return
		}
		if p[3] == "orders" && len(p) == 4 && r.Method == "GET" {
			s.orders(w, r, id)
			return
		}
		if p[3] == "history" && r.Method == "GET" {
			s.history(w, r, id)
			return
		}
		if p[3] == "symbols" && len(p) >= 5 && r.Method == "GET" {
			s.symbol(w, r, id, strings.Join(p[4:], "/"))
			return
		}
		if p[3] == "symbols" && len(p) == 4 && r.Method == "GET" {
			s.symbols(w, r, id)
			return
		}
		if p[3] == "market" && len(p) >= 5 && p[4] == "candles" && r.Method == "GET" {
			s.candles(w, r, id)
			return
		}
		if p[3] == "positions" && len(p) >= 6 && p[5] == "close" {
			s.closePosition(w, r, id, p[4])
			return
		}
		if p[3] == "account" {
			a, c, e := s.getClient(r.Context(), id)
			if e != nil {
				writeJSON(w, 503, map[string]any{"detail": e.Error()})
				return
			}
			_ = a
			writeJSON(w, 200, accountInfo(c.Account()))
			return
		}
	}
	if len(p) == 2 && p[0] == "v2" && p[1] == "accounts" && r.Method == "GET" {
		s.listAccounts(w, r)
		return
	}
	if len(p) == 3 && p[0] == "v2" && p[1] == "commands" {
		if v, ok := s.commands.Load(p[2]); ok {
			writeJSON(w, 200, v)
			return
		}
		http.NotFound(w, r)
		return
	}
	http.NotFound(w, r)
}

func main() {
	accounts, err := loadAccounts()
	if err != nil {
		log.Fatal(err)
	}
	s := &server{accounts: accounts, apiKey: os.Getenv("MT5APIGO_API_KEY")}
	addr := os.Getenv("MT5APIGO_ADDR")
	if addr == "" {
		addr = ":8092"
	}
	log.Printf("mt5api-go service listening on %s for %d accounts", addr, len(accounts))
	log.Fatal(http.ListenAndServe(addr, s))
}
