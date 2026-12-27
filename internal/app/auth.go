package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

type Role string

const (
	RoleCustomer   Role = "customer"
	RoleRestaurant Role = "restaurant"
	RoleRider      Role = "rider"
	RoleAdmin      Role = "admin"
)

func validRole(r string) bool {
	switch Role(r) {
	case RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin:
		return true
	}
	return false
}

type Principal struct {
	UserID    uuid.UUID
	Role      Role
	ProfileID uuid.UUID
	Eval      bool
}

type ctxKey string

const (
	ctxPrincipal ctxKey = "principal"
	ctxRequestID ctxKey = "request_id"
)

func requestID(ctx context.Context) string {
	v, _ := ctx.Value(ctxRequestID).(string)
	return v
}

func principalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(ctxPrincipal).(Principal)
	return p, ok
}

// mustPrincipal is for handlers mounted behind requireAuth.
func mustPrincipal(r *http.Request) Principal {
	p, _ := principalFrom(r.Context())
	return p
}

type claims struct {
	Role      string `json:"role"`
	ProfileID string `json:"profile_id,omitempty"`
	Eval      bool   `json:"eval,omitempty"`
	jwt.RegisteredClaims
}

func (a *App) issueToken(userID uuid.UUID, role Role, profileID uuid.UUID, eval bool, ttl time.Duration) (string, error) {
	now := time.Now()
	c := claims{
		Role: string(role),
		Eval: eval,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   userID.String(),
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
			Issuer:    "tomato-live",
			ID:        uuid.NewString(),
		},
	}
	if profileID != uuid.Nil {
		c.ProfileID = profileID.String()
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString([]byte(a.Cfg.JWTSecret))
}

func (a *App) parseToken(raw string) (Principal, error) {
	var c claims
	tok, err := jwt.ParseWithClaims(raw, &c, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, errUnauthorized("unexpected token signing method")
		}
		return []byte(a.Cfg.JWTSecret), nil
	}, jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer("tomato-live"))
	if err != nil || !tok.Valid {
		return Principal{}, errUnauthorized("token is invalid or expired")
	}
	uid, err := uuid.Parse(c.Subject)
	if err != nil {
		return Principal{}, errUnauthorized("token subject is not a user id")
	}
	if !validRole(c.Role) {
		return Principal{}, errUnauthorized("token carries an unknown role")
	}
	p := Principal{UserID: uid, Role: Role(c.Role), Eval: c.Eval}
	if c.ProfileID != "" {
		if pid, err := uuid.Parse(c.ProfileID); err == nil {
			p.ProfileID = pid
		}
	}
	return p, nil
}

func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if h != "" {
		parts := strings.SplitN(h, " ", 2)
		if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
			return strings.TrimSpace(parts[1])
		}
		return strings.TrimSpace(h)
	}
	if t := r.URL.Query().Get("token"); t != "" {
		return t
	}
	// Browsers send the token this way when reconnecting an EventSource.
	if t := r.URL.Query().Get("access_token"); t != "" {
		return t
	}
	return ""
}

// requireAuth rejects anything without a valid token.
func (a *App) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := bearerToken(r)
		if raw == "" {
			writeErr(w, r, errUnauthorized("missing bearer token"))
			return
		}
		p, err := a.parseToken(raw)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		ctx := context.WithValue(r.Context(), ctxPrincipal, p)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// requireRole is applied after requireAuth. Admin passes every check.
func requireRole(roles ...Role) func(http.Handler) http.Handler {
	allowed := make(map[Role]bool, len(roles)+1)
	for _, r := range roles {
		allowed[r] = true
	}
	allowed[RoleAdmin] = true
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, ok := principalFrom(r.Context())
			if !ok {
				writeErr(w, r, errUnauthorized("missing bearer token"))
				return
			}
			if !allowed[p.Role] {
				writeErr(w, r, errForbidden("role "+string(p.Role)+" may not perform this action"))
				return
			}
			next.ServeHTTP(w, r.WithContext(r.Context()))
		})
	}
}

func hashPassword(pw string) (string, error) {
	b, err := bcrypt.GenerateFromPassword([]byte(pw), bcrypt.DefaultCost)
	return string(b), err
}

func checkPassword(hash, pw string) bool {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(pw)) == nil
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// ---- handlers --------------------------------------------------------------

type registerReq struct {
	Email    string  `json:"email"`
	Password string  `json:"password"`
	Role     string  `json:"role"`
	Name     string  `json:"name"`
	Lat      float64 `json:"lat"`
	Lng      float64 `json:"lng"`
	Capacity int     `json:"capacity"`
}

type authResp struct {
	Token     string `json:"token"`
	UserID    string `json:"user_id"`
	Role      string `json:"role"`
	ProfileID string `json:"profile_id,omitempty"`
	ExpiresIn int    `json:"expires_in"`
}

func (a *App) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req registerReq
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, r, err)
		return
	}
	req.Email = strings.ToLower(strings.TrimSpace(req.Email))

	v := &validator{}
	v.check(strings.Contains(req.Email, "@") && len(req.Email) >= 5, "email must be a valid address")
	v.check(len(req.Password) >= 8, "password must be at least 8 characters")
	v.check(validRole(req.Role), "role must be one of customer, restaurant, rider, admin")
	if Role(req.Role) == RoleRestaurant {
		v.latlng(req.Lat, req.Lng, "restaurant location")
	}
	if err := v.err(); err != nil {
		writeErr(w, r, err)
		return
	}

	hash, err := hashPassword(req.Password)
	if err != nil {
		writeErr(w, r, errInternal("could not hash password"))
		return
	}

	ctx := r.Context()
	tx, err := a.DB.Begin(ctx)
	if err != nil {
		writeErr(w, r, errInternal("could not start transaction"))
		return
	}
	defer tx.Rollback(ctx)

	userID := uuid.New()
	if _, err := tx.Exec(ctx,
		`INSERT INTO users (id, email, password_hash, role, name) VALUES ($1,$2,$3,$4,$5)`,
		userID, req.Email, hash, req.Role, req.Name); err != nil {
		if strings.Contains(err.Error(), "users_email_key") {
			writeErr(w, r, errConflict("EMAIL_TAKEN", "an account with that email already exists"))
			return
		}
		writeErr(w, r, errInternal("could not create user"))
		return
	}

	var profileID uuid.UUID
	switch Role(req.Role) {
	case RoleRestaurant:
		profileID = uuid.New()
		name := req.Name
		if name == "" {
			name = "Restaurant " + profileID.String()[:8]
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO restaurants (id, user_id, name, lat, lng) VALUES ($1,$2,$3,$4,$5)`,
			profileID, userID, name, req.Lat, req.Lng); err != nil {
			writeErr(w, r, errInternal("could not create restaurant profile"))
			return
		}
	case RoleRider:
		profileID = uuid.New()
		capacity := req.Capacity
		if capacity <= 0 {
			capacity = 2
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO riders (id, user_id, name, capacity) VALUES ($1,$2,$3,$4)`,
			profileID, userID, req.Name, capacity); err != nil {
			writeErr(w, r, errInternal("could not create rider profile"))
			return
		}
	}

	if err := tx.Commit(ctx); err != nil {
		writeErr(w, r, errInternal("could not commit registration"))
		return
	}

	const ttl = 24 * time.Hour
	token, err := a.issueToken(userID, Role(req.Role), profileID, false, ttl)
	if err != nil {
		writeErr(w, r, errInternal("could not issue token"))
		return
	}
	resp := authResp{Token: token, UserID: userID.String(), Role: req.Role, ExpiresIn: int(ttl.Seconds())}
	if profileID != uuid.Nil {
		resp.ProfileID = profileID.String()
	}
	writeJSON(w, http.StatusCreated, resp)
}

type loginReq struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

func (a *App) handleLogin(w http.ResponseWriter, r *http.Request) {
	var req loginReq
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, r, err)
		return
	}
	req.Email = strings.ToLower(strings.TrimSpace(req.Email))

	var (
		userID uuid.UUID
		hash   string
		role   string
	)
	err := a.DB.QueryRow(r.Context(),
		`SELECT id, password_hash, role FROM users WHERE email=$1`, req.Email).
		Scan(&userID, &hash, &role)
	if err != nil || hash == "" || !checkPassword(hash, req.Password) {
		writeErr(w, r, errUnauthorized("email or password is incorrect"))
		return
	}

	profileID := a.profileIDFor(r.Context(), userID, Role(role))
	const ttl = 24 * time.Hour
	token, err := a.issueToken(userID, Role(role), profileID, false, ttl)
	if err != nil {
		writeErr(w, r, errInternal("could not issue token"))
		return
	}
	resp := authResp{Token: token, UserID: userID.String(), Role: role, ExpiresIn: int(ttl.Seconds())}
	if profileID != uuid.Nil {
		resp.ProfileID = profileID.String()
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *App) profileIDFor(ctx context.Context, userID uuid.UUID, role Role) uuid.UUID {
	var id uuid.UUID
	switch role {
	case RoleRider:
		_ = a.DB.QueryRow(ctx, `SELECT id FROM riders WHERE user_id=$1`, userID).Scan(&id)
	case RoleRestaurant:
		_ = a.DB.QueryRow(ctx, `SELECT id FROM restaurants WHERE user_id=$1`, userID).Scan(&id)
	}
	return id
}

func (a *App) handleMe(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	out := map[string]any{"user_id": p.UserID, "role": p.Role}
	if p.ProfileID != uuid.Nil {
		out["profile_id"] = p.ProfileID
	}
	var email, name string
	_ = a.DB.QueryRow(r.Context(), `SELECT email, name FROM users WHERE id=$1`, p.UserID).Scan(&email, &name)
	out["email"] = email
	out["name"] = name
	writeJSON(w, http.StatusOK, out)
}
