package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/mail"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"golang.org/x/crypto/bcrypt"
	"nimbus/api/openapi"
	"nimbus/internal/database"
	"nimbus/internal/executor"
	"nimbus/internal/task"
)

type Server struct {
	Store          database.Store
	Redis          *redis.Client
	NATS           *nats.Conn
	Secret, Origin string
	SecureCookies  bool
	RatePerMinute  int64
	ScalingPolicy  map[string]int
	Shutdown       context.Context
}
type identity struct {
	ID   uuid.UUID
	Role string
}
type credentials struct {
	Email    string `json:"email" binding:"required,max=254"`
	Password string `json:"password" binding:"required,min=12,max=72"`
}

func (s Server) Router() http.Handler {
	r := gin.New()
	_ = r.SetTrustedProxies(nil)
	metrics := prometheus.NewRegistry()
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "nimbus_http_requests_total", Help: "HTTP requests."}, []string{"method", "route", "status"})
	latency := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "nimbus_http_request_duration_seconds", Help: "HTTP request latency."}, []string{"method", "route"})
	metrics.MustRegister(requests, latency, collectors.NewGoCollector())
	metrics.MustRegister(collector{store: s.Store})
	r.Use(gin.Recovery(), func(c *gin.Context) {
		started := time.Now()
		id := uuid.NewString()
		c.Header("X-Request-ID", id)
		c.Header("X-Content-Type-Options", "nosniff")
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 256<<10)
		c.Next()
		method := c.Request.Method
		switch method {
		case "GET", "POST", "OPTIONS", "HEAD":
		default:
			method = "OTHER"
		}
		route := c.FullPath()
		if route == "" {
			route = "unmatched"
		}
		elapsed := time.Since(started)
		requests.WithLabelValues(method, route, strconv.Itoa(c.Writer.Status())).Inc()
		latency.WithLabelValues(method, route).Observe(elapsed.Seconds())
		slog.Info("HTTP request", "request_id", id, "method", method, "route", route, "status", c.Writer.Status(), "duration", elapsed, "task_id", c.Param("id"))
	})
	r.Use(s.cors)
	r.NoRoute(func(c *gin.Context) { problem(c, 404, "route not found") })
	r.GET("/healthz", func(c *gin.Context) { c.JSON(200, gin.H{"status": "alive"}) })
	r.GET("/readyz", s.health)
	r.GET("/openapi.json", func(c *gin.Context) { c.Data(200, "application/json", openapi.Spec) })
	r.GET("/metrics", gin.WrapH(promhttp.HandlerFor(metrics, promhttp.HandlerOpts{})))
	v := r.Group("/api/v1")
	v.POST("/auth/register", s.rate, s.register)
	v.POST("/auth/login", s.rate, s.login)
	v.Use(s.authenticate, s.rate)
	v.POST("/auth/logout", s.logout)
	v.GET("/auth/me", func(c *gin.Context) { u := user(c); c.JSON(200, gin.H{"id": u.ID, "role": u.Role}) })
	v.POST("/tasks", s.submit)
	v.GET("/tasks", s.tasks)
	v.GET("/tasks/:id", s.getTask)
	v.POST("/tasks/:id/cancel", s.change(task.Cancelled))
	v.POST("/tasks/:id/retry", s.change(task.Retrying))
	v.GET("/tasks/:id/logs", s.history(false))
	v.GET("/tasks/:id/events", s.history(false))
	v.GET("/tasks/:id/attempts", s.history(true))
	v.GET("/workers", s.workers)
	v.GET("/workers/:id", s.workers)
	v.GET("/workers/:id/metrics", s.workers)
	v.GET("/system/health", s.health)
	v.GET("/system/stats", s.stats)
	v.GET("/system/queue", s.stats)
	v.GET("/system/scaling-events", s.scaling)
	r.GET("/ws/events", s.authenticate, s.rate, s.socket)
	return r
}
func (s Server) cors(c *gin.Context) {
	origin := c.GetHeader("Origin")
	if origin != "" {
		if origin != s.Origin {
			problem(c, 403, "origin is forbidden")
			return
		}
		c.Header("Vary", "Origin")
		c.Header("Access-Control-Allow-Origin", origin)
		c.Header("Access-Control-Allow-Credentials", "true")
		c.Header("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key")
		c.Header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	}
	if c.Request.Method == http.MethodOptions {
		c.AbortWithStatus(204)
		return
	}
	c.Next()
}

var rateLimit = redis.NewScript(`local n=redis.call('INCR',KEYS[1]); if n==1 then redis.call('EXPIRE',KEYS[1],60) end; return n`)

func (s Server) rate(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), time.Second)
	defer cancel()
	key := "api"
	limit := s.RatePerMinute
	if limit <= 0 {
		limit = 600
	}
	subject := c.ClientIP()
	if u, ok := c.Get("identity"); ok {
		subject = u.(identity).ID.String()
	}
	if strings.HasPrefix(c.FullPath(), "/api/v1/auth/") && c.Request.Method == "POST" {
		key = "auth"
		limit = 15
	}
	count, err := rateLimit.Run(ctx, s.Redis, []string{"nimbus:rate:" + key + ":" + subject}).Int64()
	if err != nil {
		problem(c, 503, "rate limiter unavailable")
		return
	}
	if count > limit {
		c.Header("Retry-After", "60")
		problem(c, 429, "rate limit exceeded")
		return
	}
	c.Next()
}
func problem(c *gin.Context, code int, msg string) {
	c.AbortWithStatusJSON(code, gin.H{"error": msg, "request_id": c.Writer.Header().Get("X-Request-ID")})
}
func storageError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		problem(c, 404, "resource not found")
	case errors.Is(err, database.ErrConflict):
		problem(c, 409, err.Error())
	default:
		slog.Error("gateway persistence", "request_id", c.Writer.Header().Get("X-Request-ID"), "error", err)
		problem(c, 503, "persistence unavailable")
	}
}
func bind(c *gin.Context, target any) bool {
	if err := c.ShouldBindJSON(target); err != nil {
		var size *http.MaxBytesError
		if errors.As(err, &size) {
			problem(c, 413, "request is too large")
		} else {
			problem(c, 400, "invalid request body")
		}
		return false
	}
	return true
}
func (s Server) register(c *gin.Context) {
	var in credentials
	if !bind(c, &in) {
		return
	}
	in.Email = strings.ToLower(strings.TrimSpace(in.Email))
	address, err := mail.ParseAddress(in.Email)
	if err != nil || address.Address != in.Email || len(in.Password) > 72 {
		problem(c, 400, "invalid email or password")
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(in.Password), bcrypt.DefaultCost)
	if err != nil {
		storageError(c, err)
		return
	}
	id := uuid.New()
	_, err = s.Store.DB.Exec(c.Request.Context(), "INSERT INTO users(id,email,password_hash) VALUES($1,$2,$3)", id, in.Email, string(hash))
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "23505" {
		problem(c, 409, "email already registered")
		return
	}
	if err != nil {
		storageError(c, err)
		return
	}
	c.JSON(201, gin.H{"id": id, "email": in.Email})
}

var dummyHash = []byte("$2a$10$C6UzMDM.H6dfI/f/IKxGhu5WQJ6L6rM7fGfwdo8zxnhOvsF7HHwzK")

func (s Server) login(c *gin.Context) {
	var in credentials
	if !bind(c, &in) {
		return
	}
	var id uuid.UUID
	var hash, role string
	err := s.Store.DB.QueryRow(c.Request.Context(), "SELECT id,password_hash,role FROM users WHERE email=$1", strings.ToLower(strings.TrimSpace(in.Email))).Scan(&id, &hash, &role)
	if errors.Is(err, pgx.ErrNoRows) {
		_ = bcrypt.CompareHashAndPassword(dummyHash, []byte(in.Password))
		problem(c, 401, "invalid credentials")
		return
	}
	if err != nil {
		storageError(c, err)
		return
	}
	if bcrypt.CompareHashAndPassword([]byte(hash), []byte(in.Password)) != nil {
		problem(c, 401, "invalid credentials")
		return
	}
	now := time.Now()
	claims := jwt.RegisteredClaims{Subject: id.String(), Issuer: "nimbus", Audience: jwt.ClaimStrings{"nimbus-api"}, IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour))}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(s.Secret))
	if err != nil {
		storageError(c, err)
		return
	}
	http.SetCookie(c.Writer, &http.Cookie{Name: "nimbus_session", Value: token, Path: "/", MaxAge: 3600, HttpOnly: true, Secure: s.SecureCookies, SameSite: http.SameSiteStrictMode})
	c.Header("Cache-Control", "no-store")
	c.JSON(200, gin.H{"token": token, "role": role, "expires_in": 3600})
}
func (s Server) logout(c *gin.Context) {
	http.SetCookie(c.Writer, &http.Cookie{Name: "nimbus_session", Path: "/", MaxAge: -1, HttpOnly: true, Secure: s.SecureCookies, SameSite: http.SameSiteStrictMode})
	c.Status(http.StatusNoContent)
}
func (s Server) authenticate(c *gin.Context) {
	encoded, ok := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
	if !ok {
		encoded, _ = c.Cookie("nimbus_session")
	}
	if len(encoded) > 2048 {
		problem(c, 401, "invalid session")
		return
	}
	claims := new(jwt.RegisteredClaims)
	_, err := jwt.ParseWithClaims(encoded, claims, func(*jwt.Token) (any, error) { return []byte(s.Secret), nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer("nimbus"), jwt.WithAudience("nimbus-api"), jwt.WithExpirationRequired())
	if err != nil {
		problem(c, 401, "invalid session")
		return
	}
	id, err := uuid.Parse(claims.Subject)
	if err != nil {
		problem(c, 401, "invalid session")
		return
	}
	var role string
	err = s.Store.DB.QueryRow(c.Request.Context(), "SELECT role FROM users WHERE id=$1", id).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		problem(c, 401, "invalid session")
		return
	}
	if err != nil {
		storageError(c, err)
		return
	}
	c.Set("identity", identity{id, role})
	c.Set("expires", claims.ExpiresAt.Time)
	c.Next()
}
func user(c *gin.Context) identity { return c.MustGet("identity").(identity) }
func (s Server) submit(c *gin.Context) {
	var in database.Submission
	if !bind(c, &in) {
		return
	}
	in.Name = strings.TrimSpace(in.Name)
	if in.Name == "" {
		problem(c, 400, "task name is required")
		return
	}
	if _, err := executor.Parse(in.Type, in.Input); err != nil {
		problem(c, 400, err.Error())
		return
	}
	key := strings.TrimSpace(c.GetHeader("Idempotency-Key"))
	if len(key) > 128 {
		problem(c, 400, "idempotency key is too long")
		return
	}
	t, created, err := s.Store.Submit(c.Request.Context(), user(c).ID, key, in)
	if err != nil {
		storageError(c, err)
		return
	}
	code := 200
	if created {
		code = 201
	}
	c.Header("Location", "/api/v1/tasks/"+t.ID.String())
	c.JSON(code, t)
}
func paging(c *gin.Context) (int, int, bool) {
	limit, e1 := strconv.Atoi(c.DefaultQuery("limit", "25"))
	offset, e2 := strconv.Atoi(c.DefaultQuery("offset", "0"))
	if e1 != nil || e2 != nil || limit < 1 || limit > 100 || offset < 0 || offset > 1000000 {
		problem(c, 400, "invalid pagination")
		return 0, 0, false
	}
	return limit, offset, true
}
func parseID(c *gin.Context) (uuid.UUID, bool) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		problem(c, 400, "invalid resource ID")
	}
	return id, err == nil
}
func (s Server) tasks(c *gin.Context) {
	limit, offset, ok := paging(c)
	if !ok {
		return
	}
	state, search := c.Query("status"), c.Query("q")
	switch task.State(state) {
	case "", task.Pending, task.Queued, task.Running, task.Retrying, task.Completed, task.Failed, task.Cancelled:
	default:
		problem(c, 400, "invalid task status")
		return
	}
	if len(search) > 120 {
		problem(c, 400, "search is too long")
		return
	}
	data, err := s.Store.List(c.Request.Context(), user(c).ID, state, search, limit, offset)
	if err != nil {
		storageError(c, err)
		return
	}
	c.JSON(200, gin.H{"items": data, "limit": limit, "offset": offset})
}
func (s Server) getTask(c *gin.Context) {
	id, ok := parseID(c)
	if !ok {
		return
	}
	t, err := s.Store.Get(c.Request.Context(), user(c).ID, id)
	if err != nil {
		storageError(c, err)
		return
	}
	c.JSON(200, t)
}
func (s Server) change(next task.State) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, ok := parseID(c)
		if !ok {
			return
		}
		t, err := s.Store.Change(c.Request.Context(), user(c).ID, id, next)
		if err != nil {
			storageError(c, err)
			return
		}
		c.JSON(200, t)
	}
}
func (s Server) history(attempts bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, ok := parseID(c)
		if !ok {
			return
		}
		limit, offset, ok := paging(c)
		if !ok {
			return
		}
		if _, err := s.Store.Get(c.Request.Context(), user(c).ID, id); err != nil {
			storageError(c, err)
			return
		}
		query := "SELECT to_jsonb(e) FROM task_events e WHERE task_id=$1 ORDER BY id DESC LIMIT $2 OFFSET $3"
		if attempts {
			query = "SELECT to_jsonb(a) FROM task_attempts a WHERE task_id=$1 ORDER BY started_at DESC,id DESC LIMIT $2 OFFSET $3"
		}
		data, err := s.Store.JSONRows(c.Request.Context(), query, id, limit, offset)
		if err != nil {
			storageError(c, err)
			return
		}
		c.JSON(200, gin.H{"items": data})
	}
}
func (s Server) workers(c *gin.Context) {
	// Worker telemetry is visible to authenticated users. Administrative mutations are internal RPCs.
	const view = `SELECT to_jsonb(w) || jsonb_build_object('available_slots',greatest(0,slots-active),'uptime_seconds',extract(epoch from now()-registered_at)) FROM workers w`
	if c.Param("id") != "" {
		id, ok := parseID(c)
		if !ok {
			return
		}
		var result json.RawMessage
		err := s.Store.DB.QueryRow(c.Request.Context(), view+" WHERE id=$1", id).Scan(&result)
		if err != nil {
			storageError(c, err)
			return
		}
		c.JSON(200, result)
		return
	}
	limit, offset, ok := paging(c)
	if !ok {
		return
	}
	data, err := s.Store.JSONRows(c.Request.Context(), view+" ORDER BY last_heartbeat DESC,id LIMIT $1 OFFSET $2", limit, offset)
	if err != nil {
		storageError(c, err)
		return
	}
	c.JSON(200, gin.H{"items": data})
}
func (s Server) scaling(c *gin.Context) {
	limit, offset, ok := paging(c)
	if !ok {
		return
	}
	data, err := s.Store.JSONRows(c.Request.Context(), "SELECT to_jsonb(e) FROM scaling_events e ORDER BY id DESC LIMIT $1 OFFSET $2", limit, offset)
	if err != nil {
		storageError(c, err)
		return
	}
	c.JSON(200, gin.H{"items": data})
}
func (s Server) stats(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	u := user(c)
	key := "nimbus:stats:" + u.ID.String() + ":" + u.Role
	if cached, err := s.Redis.Get(ctx, key).Bytes(); err == nil {
		c.Data(200, "application/json", cached)
		return
	}
	var data json.RawMessage
	err := s.Store.DB.QueryRow(ctx, `SELECT jsonb_build_object(
 'total', count(*), 'running', count(*) FILTER(WHERE status='RUNNING'),
 'completed', count(*) FILTER(WHERE status='COMPLETED'), 'failed', count(*) FILTER(WHERE status='FAILED'),
 'pending', count(*) FILTER(WHERE status IN ('PENDING','RETRYING')),
 'average_ms', coalesce(avg(extract(epoch from completed_at-started_at)*1000) FILTER(WHERE status='COMPLETED'),0),
 'throughput_per_minute', count(*) FILTER(WHERE status='COMPLETED' AND completed_at>now()-interval '1 minute'),
 'queue_depth', (SELECT count(*) FROM tasks WHERE status='QUEUED'),
 'active_workers', (SELECT count(*) FROM workers WHERE status IN ('IDLE','BUSY')),
 'worker_utilization', (SELECT coalesce(sum(active)::float8/nullif(sum(slots),0)*100,0) FROM workers WHERE status IN ('IDLE','BUSY')),
 'cpu', (SELECT coalesce(avg(cpu),0) FROM workers WHERE status IN ('IDLE','BUSY')),
 'memory', (SELECT coalesce(avg(memory),0) FROM workers WHERE status IN ('IDLE','BUSY')),
 'desired_workers', (SELECT desired_replicas FROM scaling_events ORDER BY id DESC LIMIT 1), 'scaling_policy', $3::jsonb
 ) FROM tasks WHERE user_id=$1 OR $2`, u.ID, u.Role == "admin", s.ScalingPolicy).Scan(&data)
	if err != nil {
		storageError(c, err)
		return
	}
	_ = s.Redis.Set(ctx, key, []byte(data), 2*time.Second).Err()
	c.Data(200, "application/json", data)
}
func (s Server) health(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()
	checks := gin.H{"postgres": s.Store.DB.Ping(ctx) == nil, "redis": s.Redis.Ping(ctx).Err() == nil, "nats": s.NATS.IsConnected()}
	code := 200
	for _, ok := range checks {
		if !ok.(bool) {
			code = 503
		}
	}
	c.JSON(code, checks)
}
func (s Server) socket(c *gin.Context) {
	if c.GetHeader("Origin") != s.Origin {
		problem(c, 403, "WebSocket origin is forbidden")
		return
	}
	events := make(chan []byte, 32)
	owner := user(c).ID
	sub, err := s.NATS.Subscribe("nimbus.live", func(msg *nats.Msg) {
		var envelope struct {
			Owner *uuid.UUID `json:"user_id"`
			Task  *uuid.UUID `json:"task_id"`
		}
		if json.Unmarshal(msg.Data, &envelope) != nil || (envelope.Task != nil && (envelope.Owner == nil || *envelope.Owner != owner)) {
			return
		}
		select {
		case events <- msg.Data:
		default:
		}
	})
	if err != nil {
		problem(c, 503, "event broker unavailable")
		return
	}
	defer sub.Unsubscribe()
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == s.Origin }}
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	ctx, cancel := context.WithDeadline(c.Request.Context(), c.MustGet("expires").(time.Time))
	defer cancel()
	conn.SetReadLimit(1024)
	_ = conn.SetReadDeadline(time.Now().Add(45 * time.Second))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(45 * time.Second)) })
	go func() {
		defer cancel()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.Shutdown.Done():
			return
		case msg := <-events:
			_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
			if err = conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ping.C:
			if err = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(3*time.Second)); err != nil {
				return
			}
		}
	}
}

func Serve(ctx context.Context, addr string, handler http.Handler) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 60 * time.Second}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err = srv.Shutdown(shutdown); err != nil {
			_ = srv.Close()
			return err
		}
		<-done
		return nil
	}
}
