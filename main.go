package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

type CreateAccountRequest struct {
	ID           string `json:"id"`
	OwnerName    string `json:"owner_name"`
	InitialCents int64  `json:"initial_cents"`
}

type TransferRequest struct {
	FromAccountID string `json:"from_account_id"`
	ToAccountID   string `json:"to_account_id"`
	AmountCents   int64  `json:"amount_cents"`
}

type TransferResponse struct {
	TransferID string `json:"transfer_id,omitempty"`
	Status     string `json:"status"`
	Message    string `json:"message"`
}

type AccountMismatch struct {
	AccountID     string `json:"account_id"`
	CachedBalance int64  `json:"cached_balance_cents"`
	LedgerSum     int64  `json:"ledger_sum_cents"`
}

type ReconciliationReport struct {
	Balanced       bool              `json:"balanced"`
	GlobalNetCents int64             `json:"global_net_cents"`
	AccountsTotal  int               `json:"accounts_checked"`
	Mismatches     []AccountMismatch `json:"mismatches"`
}

func main() {
	dbURL := getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/vaultledger?sslmode=disable")
	brokers := getEnv("KAFKA_BROKERS", "localhost:9092")

	cfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		log.Fatalf("invalid DATABASE_URL: %v", err)
	}
	cfg.MaxConns = 30
	cfg.MinConns = 5

	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		log.Fatalf("unable to connect to postgres: %v", err)
	}
	defer pool.Close()

	// Start background transactional outbox relay
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go runOutboxWorker(ctx, pool, strings.Split(brokers, ","))

	mux := newRouter(pool)

	log.Println("VaultLedger listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

func newRouter(pool *pgxpool.Pool) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	// Create a new account (with optional seeded initial balance via double-entry genesis)
	mux.HandleFunc("POST /accounts", func(w http.ResponseWriter, r *http.Request) {
		var req CreateAccountRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID == "" || req.OwnerName == "" || req.InitialCents < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id, owner_name, and non-negative initial_cents required"})
			return
		}

		tx, err := pool.Begin(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "tx begin failed"})
			return
		}
		defer tx.Rollback(r.Context())

		_, err = tx.Exec(r.Context(),
			"INSERT INTO accounts (id, owner_name, balance_cents) VALUES ($1, $2, $3)",
			req.ID, req.OwnerName, req.InitialCents,
		)
		if err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "account already exists or invalid"})
			return
		}

		// Record balanced genesis entry if initial_cents > 0 so ledger sum stays 0
		if req.InitialCents > 0 {
			_, _ = tx.Exec(r.Context(),
				"INSERT INTO accounts (id, owner_name, balance_cents) VALUES ('system_treasury', 'System Treasury', 0) ON CONFLICT (id) DO NOTHING",
			)
			genesisID := uuid.New()
			_, err = tx.Exec(r.Context(),
				"INSERT INTO transfers (id, from_account_id, to_account_id, amount_cents) VALUES ($1, 'system_treasury', $2, $3)",
				genesisID, req.ID, req.InitialCents,
			)
			if err == nil {
				_, _ = tx.Exec(r.Context(),
					"INSERT INTO ledger_entries (transfer_id, account_id, amount_cents, entry_type) VALUES ($1, 'system_treasury', $2, 'DEBIT'), ($1, $3, $4, 'CREDIT')",
					genesisID, -req.InitialCents, req.ID, req.InitialCents,
				)
			}
		}

		if err := tx.Commit(r.Context()); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "commit failed"})
			return
		}

		writeJSON(w, http.StatusCreated, map[string]any{
			"id":            req.ID,
			"owner_name":    req.OwnerName,
			"balance_cents": req.InitialCents,
		})
	})

	// Get account balance + full double-entry ledger history
	mux.HandleFunc("GET /accounts/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		var owner string
		var balance int64
		err := pool.QueryRow(r.Context(),
			"SELECT owner_name, balance_cents FROM accounts WHERE id = $1", id,
		).Scan(&owner, &balance)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "account not found"})
			return
		}

		rows, err := pool.Query(r.Context(),
			"SELECT transfer_id, amount_cents, entry_type, created_at FROM ledger_entries WHERE account_id = $1 ORDER BY id DESC LIMIT 50",
			id,
		)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to fetch history"})
			return
		}
		defer rows.Close()

		var history []map[string]any
		for rows.Next() {
			var tid uuid.UUID
			var amt int64
			var etype string
			var ts time.Time
			if err := rows.Scan(&tid, &amt, &etype, &ts); err == nil {
				history = append(history, map[string]any{
					"transfer_id":  tid,
					"amount_cents": amt,
					"entry_type":   etype,
					"created_at":   ts,
				})
			}
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"id":            id,
			"owner_name":    owner,
			"balance_cents": balance,
			"history":       history,
		})
	})

	// Execute an idempotent double-entry transfer + transactional outbox event
	mux.HandleFunc("POST /transfers", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		idemKey := r.Header.Get("Idempotency-Key")
		if idemKey == "" {
			writeJSON(w, http.StatusBadRequest, TransferResponse{Status: "error", Message: "Idempotency-Key header is required"})
			return
		}

		var req TransferRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil ||
			req.FromAccountID == "" || req.ToAccountID == "" ||
			req.FromAccountID == req.ToAccountID || req.AmountCents <= 0 {
			writeJSON(w, http.StatusBadRequest, TransferResponse{Status: "error", Message: "valid distinct accounts and positive amount_cents required"})
			return
		}

		status, resp, replayed := executeTransfer(ctx, pool, idemKey, req)
		if replayed {
			w.Header().Set("X-Idempotent-Replay", "true")
		}
		writeJSON(w, status, resp)
	})

	// Reconciliation endpoint: audits every account balance against ledger_entries
	mux.HandleFunc("GET /reconcile", func(w http.ResponseWriter, r *http.Request) {
		report, err := reconcileLedger(r.Context(), pool)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		status := http.StatusOK
		if !report.Balanced {
			status = http.StatusConflict
		}
		writeJSON(w, status, report)
	})

	return mux
}

func executeTransfer(ctx context.Context, pool *pgxpool.Pool, idemKey string, req TransferRequest) (int, TransferResponse, bool) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return http.StatusInternalServerError, TransferResponse{Status: "error", Message: "transaction failed"}, false
	}
	defer tx.Rollback(ctx)

	// 1. Check Idempotency-Key
	var cachedStatus int
	var cachedBody []byte
	err = tx.QueryRow(ctx,
		"SELECT response_status, response_body FROM idempotency_keys WHERE key = $1",
		idemKey,
	).Scan(&cachedStatus, &cachedBody)
	if err == nil {
		var cachedResp TransferResponse
		_ = json.Unmarshal(cachedBody, &cachedResp)
		return cachedStatus, cachedResp, true
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return http.StatusInternalServerError, TransferResponse{Status: "error", Message: "idempotency check failed"}, false
	}

	// 2. Lock both accounts in deterministic lexicographical order to prevent deadlocks
	ids := []string{req.FromAccountID, req.ToAccountID}
	sort.Strings(ids)

	balances := make(map[string]int64, 2)
	for _, id := range ids {
		var bal int64
		err = tx.QueryRow(ctx,
			"SELECT balance_cents FROM accounts WHERE id = $1 FOR UPDATE",
			id,
		).Scan(&bal)
		if err != nil {
			return http.StatusNotFound, TransferResponse{Status: "error", Message: fmt.Sprintf("account %s not found", id)}, false
		}
		balances[id] = bal
	}

	var status int
	var resp TransferResponse

	if balances[req.FromAccountID] < req.AmountCents {
		status = http.StatusUnprocessableEntity
		resp = TransferResponse{
			Status:  "insufficient_funds",
			Message: "source account balance is too low",
		}
	} else {
		transferID := uuid.New()

		// 3. Update cached balances
		_, err = tx.Exec(ctx, "UPDATE accounts SET balance_cents = balance_cents - $1 WHERE id = $2", req.AmountCents, req.FromAccountID)
		if err != nil {
			return http.StatusInternalServerError, TransferResponse{Status: "error", Message: "debit update failed"}, false
		}
		_, err = tx.Exec(ctx, "UPDATE accounts SET balance_cents = balance_cents + $1 WHERE id = $2", req.AmountCents, req.ToAccountID)
		if err != nil {
			return http.StatusInternalServerError, TransferResponse{Status: "error", Message: "credit update failed"}, false
		}

		// 4. Write transfer record + matching DEBIT and CREDIT entries (sums to 0)
		_, err = tx.Exec(ctx,
			"INSERT INTO transfers (id, from_account_id, to_account_id, amount_cents) VALUES ($1, $2, $3, $4)",
			transferID, req.FromAccountID, req.ToAccountID, req.AmountCents,
		)
		if err != nil {
			return http.StatusInternalServerError, TransferResponse{Status: "error", Message: "transfer insert failed"}, false
		}

		_, err = tx.Exec(ctx,
			`INSERT INTO ledger_entries (transfer_id, account_id, amount_cents, entry_type)
			 VALUES ($1, $2, $3, 'DEBIT'), ($1, $4, $5, 'CREDIT')`,
			transferID, req.FromAccountID, -req.AmountCents, req.ToAccountID, req.AmountCents,
		)
		if err != nil {
			return http.StatusInternalServerError, TransferResponse{Status: "error", Message: "ledger write failed"}, false
		}

		// 5. Write TransferCompleted event into transactional outbox
		eventPayload, _ := json.Marshal(map[string]any{
			"event_type":      "TransferCompleted",
			"transfer_id":     transferID.String(),
			"from_account_id": req.FromAccountID,
			"to_account_id":   req.ToAccountID,
			"amount_cents":    req.AmountCents,
			"timestamp":       time.Now().UTC().Format(time.RFC3339Nano),
		})
		_, err = tx.Exec(ctx,
			"INSERT INTO outbox_events (topic, event_key, payload) VALUES ('transfer-events', $1, $2)",
			transferID.String(), eventPayload,
		)
		if err != nil {
			return http.StatusInternalServerError, TransferResponse{Status: "error", Message: "outbox insert failed"}, false
		}

		status = http.StatusOK
		resp = TransferResponse{
			TransferID: transferID.String(),
			Status:     "completed",
			Message:    "transfer settled",
		}
	}

	// 6. Save idempotency response inside the same atomic transaction
	respBytes, _ := json.Marshal(resp)
	_, err = tx.Exec(ctx,
		"INSERT INTO idempotency_keys (key, response_status, response_body) VALUES ($1, $2, $3)",
		idemKey, status, respBytes,
	)
	if err != nil {
		return http.StatusInternalServerError, TransferResponse{Status: "error", Message: "idempotency persist failed"}, false
	}

	if err := tx.Commit(ctx); err != nil {
		return http.StatusInternalServerError, TransferResponse{Status: "error", Message: "commit failed"}, false
	}

	return status, resp, false
}

func reconcileLedger(ctx context.Context, pool *pgxpool.Pool) (ReconciliationReport, error) {
	// Exclude seeded accounts without genesis entries if checking strict ledger sum,
	// or check every account's delta against its ledger_entries.
	rows, err := pool.Query(ctx, `
		SELECT
			a.id,
			a.balance_cents,
			COALESCE(SUM(le.amount_cents), 0) AS ledger_sum
		FROM accounts a
		LEFT JOIN ledger_entries le ON a.id = le.account_id
		GROUP BY a.id, a.balance_cents
	`)
	if err != nil {
		return ReconciliationReport{}, err
	}
	defer rows.Close()

	var globalNet int64
	_ = pool.QueryRow(ctx, "SELECT COALESCE(SUM(amount_cents), 0) FROM ledger_entries").Scan(&globalNet)

	mismatches := []AccountMismatch{}
	count := 0
	for rows.Next() {
		var id string
		var cached, ledgerSum int64
		if err := rows.Scan(&id, &cached, &ledgerSum); err != nil {
			return ReconciliationReport{}, err
		}
		count++
		if cached != ledgerSum {
			mismatches = append(mismatches, AccountMismatch{
				AccountID:     id,
				CachedBalance: cached,
				LedgerSum:     ledgerSum,
			})
		}
	}

	return ReconciliationReport{
		Balanced:       globalNet == 0 && len(mismatches) == 0,
		GlobalNetCents: globalNet,
		AccountsTotal:  count,
		Mismatches:     mismatches,
	}, nil
}

func runOutboxWorker(ctx context.Context, pool *pgxpool.Pool, brokers []string) {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        "transfer-events",
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}
	defer writer.Close()

	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			publishPendingOutbox(ctx, pool, writer)
		}
	}
}

func publishPendingOutbox(ctx context.Context, pool *pgxpool.Pool, writer *kafka.Writer) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, event_key, payload
		FROM outbox_events
		WHERE published = FALSE
		ORDER BY id ASC
		LIMIT 50
		FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		return
	}

	type outboxRow struct {
		id      int64
		key     string
		payload []byte
	}
	var batch []outboxRow
	for rows.Next() {
		var r outboxRow
		if err := rows.Scan(&r.id, &r.key, &r.payload); err == nil {
			batch = append(batch, r)
		}
	}
	rows.Close()

	if len(batch) == 0 {
		return
	}

	msgs := make([]kafka.Message, 0, len(batch))
	ids := make([]int64, 0, len(batch))
	for _, b := range batch {
		msgs = append(msgs, kafka.Message{
			Key:   []byte(b.key),
			Value: b.payload,
		})
		ids = append(ids, b.id)
	}

	pubCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := writer.WriteMessages(pubCtx, msgs...); err != nil {
		// Broker unavailable — leave unpublished so it retries safely next tick
		return
	}

	_, err = tx.Exec(ctx, "UPDATE outbox_events SET published = TRUE WHERE id = ANY($1)", ids)
	if err != nil {
		return
	}
	_ = tx.Commit(ctx)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
