package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestConcurrent1000TransfersAndReconciliation(t *testing.T) {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://postgres:postgres@localhost:5432/vaultledger?sslmode=disable"
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Skipf("skipping integration test (postgres unavailable): %v", err)
	}
	defer pool.Close()

	// Clean slate for deterministic verification
	_, err = pool.Exec(ctx, "TRUNCATE outbox_events, idempotency_keys, ledger_entries, transfers, accounts CASCADE")
	if err != nil {
		t.Fatalf("failed to truncate tables: %v", err)
	}

	// Seed system_treasury + 2 test accounts with $50,000.00 (5,000,000 cents) each
	_, err = pool.Exec(ctx, `
		INSERT INTO accounts (id, owner_name, balance_cents) VALUES
			('system_treasury', 'Treasury', 0),
			('user-a', 'Alice', 5000000),
			('user-b', 'Bob', 5000000)
	`)
	if err != nil {
		t.Fatalf("failed to seed accounts: %v", err)
	}

	// Write balanced genesis entries so reconciliation starts at 0
	_, err = pool.Exec(ctx, `
		WITH t1 AS (
			INSERT INTO transfers (id, from_account_id, to_account_id, amount_cents)
			VALUES (gen_random_uuid(), 'system_treasury', 'user-a', 5000000) RETURNING id
		), t2 AS (
			INSERT INTO transfers (id, from_account_id, to_account_id, amount_cents)
			VALUES (gen_random_uuid(), 'system_treasury', 'user-b', 5000000) RETURNING id
		)
		INSERT INTO ledger_entries (transfer_id, account_id, amount_cents, entry_type)
		SELECT id, 'system_treasury', -5000000, 'DEBIT' FROM t1
		UNION ALL SELECT id, 'user-a', 5000000, 'CREDIT' FROM t1
		UNION ALL SELECT id, 'system_treasury', -5000000, 'DEBIT' FROM t2
		UNION ALL SELECT id, 'user-b', 5000000, 'CREDIT' FROM t2
	`)
	if err != nil {
		t.Fatalf("failed to seed genesis ledger: %v", err)
	}

	const parallelTransfers = 1000
	var wg sync.WaitGroup
	wg.Add(parallelTransfers)

	for i := 0; i < parallelTransfers; i++ {
		go func(idx int) {
			defer wg.Done()
			from, to := "user-a", "user-b"
			if idx%2 == 1 {
				from, to = "user-b", "user-a"
			}
			status, _, _ := executeTransfer(ctx, pool, fmt.Sprintf("parallel-key-%d", idx), TransferRequest{
				FromAccountID: from,
				ToAccountID:   to,
				AmountCents:   100, // $1.00
			})
			if status != http.StatusOK {
				t.Errorf("transfer %d failed with status %d", idx, status)
			}
		}(i)
	}
	wg.Wait()

	// Verify idempotent replay does not double-transfer
	status, _, replayed := executeTransfer(ctx, pool, "parallel-key-0", TransferRequest{
		FromAccountID: "user-a",
		ToAccountID:   "user-b",
		AmountCents:   100,
	})
	if status != http.StatusOK || !replayed {
		t.Fatalf("expected idempotent replay (200, true), got (%d, %v)", status, replayed)
	}

	// Verify conservation of money ($100,000.00 total across user-a + user-b)
	var balA, balB int64
	_ = pool.QueryRow(ctx, "SELECT balance_cents FROM accounts WHERE id = 'user-a'").Scan(&balA)
	_ = pool.QueryRow(ctx, "SELECT balance_cents FROM accounts WHERE id = 'user-b'").Scan(&balB)
	if balA+balB != 10000000 {
		t.Fatalf("money created or lost! balA=%d balB=%d sum=%d (expected 10000000)", balA, balB, balA+balB)
	}

	// Run full reconciliation check
	report, err := reconcileLedger(ctx, pool)
	if err != nil {
		t.Fatalf("reconcile error: %v", err)
	}
	if !report.Balanced || report.GlobalNetCents != 0 || len(report.Mismatches) != 0 {
		t.Fatalf("ledger failed reconciliation: %+v", report)
	}
}
