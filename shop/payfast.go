package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// ChargeResult is what we learned from PayFast.
type ChargeResult int

const (
	Charged     ChargeResult = iota // the card was charged
	Declined                        // PayFast said no: the card was declined
	Unavailable                     // nothing was charged: PayFast refused the connection or answered 5xx
	Unknown                         // the request may have reached PayFast, but no answer came back
)

const (
	maxAttempts      = 3
	failureThreshold = 3
	openDuration     = 5 * time.Second
)

type circuitState int

const (
	circuitClosed circuitState = iota
	circuitOpen
	circuitHalfOpen
)

type circuitBreaker struct {
	mu               sync.Mutex
	state            circuitState
	failures         int
	openedAt         time.Time
	halfOpenInFlight bool
}

func (cb *circuitBreaker) allow() (bool, bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	switch cb.state {
	case circuitClosed:
		return true, false
	case circuitOpen:
		if time.Since(cb.openedAt) >= openDuration {
			cb.state = circuitHalfOpen
			cb.halfOpenInFlight = true
			return true, true
		}
		return false, false
	case circuitHalfOpen:
		if cb.halfOpenInFlight {
			return false, false
		}
		cb.halfOpenInFlight = true
		return true, true
	default:
		return false, false
	}
}

func (cb *circuitBreaker) record(res ChargeResult, wasHalfOpen bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if wasHalfOpen {
		cb.halfOpenInFlight = false
	}
	if res == Charged || res == Declined {
		cb.state = circuitClosed
		cb.failures = 0
		return
	}
	if wasHalfOpen {
		cb.state = circuitOpen
		cb.openedAt = time.Now()
		return
	}
	cb.failures++
	if cb.failures >= failureThreshold {
		cb.state = circuitOpen
		cb.openedAt = time.Now()
	}
}

type PayFast struct {
	base    string
	client  *http.Client
	breaker circuitBreaker
}

func NewPayFast(base string, timeout time.Duration) *PayFast {
	if timeout <= 0 {
		timeout = 800 * time.Millisecond
	}
	return &PayFast{base: base, client: &http.Client{Timeout: timeout}}
}

// Charge charges the card for one order.
// PayFast is sometimes flaky on the café wifi, so we try a few times.
func (p *PayFast) Charge(ctx context.Context, orderID int64, amountCents int, card string) ChargeResult {
	allowed, halfOpen := p.breaker.allow()
	if !allowed {
		log.Printf("payfast order=%d circuit=open next_wait=none", orderID)
		return Unavailable
	}
	res := p.chargeWithRetries(ctx, orderID, amountCents, card)
	p.breaker.record(res, halfOpen)
	return res
}

func (p *PayFast) chargeWithRetries(ctx context.Context, orderID int64, amountCents int, card string) ChargeResult {
	body, _ := json.Marshal(map[string]any{"order_id": orderID, "amount_cents": amountCents, "card": card})

	result := Unavailable
	sawUnknown := false
	key := newID()
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		code, err := p.post(ctx, key, body)
		switch {
		case err == nil && (code == http.StatusCreated || code == http.StatusOK):
			return Charged
		case err == nil && code == http.StatusPaymentRequired:
			log.Printf("payfast order=%d attempt=%d result=%s next_wait=none", orderID, attempt, describe(code, err))
			return Declined
		case err != nil && refused(err):
			result = Unavailable
		case err != nil:
			sawUnknown = true
			result = Unknown
		default:
			result = Unavailable
		}

		if !isRetryable(code, err) || attempt == maxAttempts {
			log.Printf("payfast order=%d attempt=%d result=%s next_wait=none", orderID, attempt, describe(code, err))
			break
		}
		wait := backoffWait(attempt)
		log.Printf("payfast order=%d attempt=%d result=%s next_wait=%dms", orderID, attempt, describe(code, err), wait.Milliseconds())
		time.Sleep(wait)
	}
	if sawUnknown {
		return Unknown
	}
	return result
}

func isRetryable(code int, err error) bool {
	if err != nil {
		return true
	}
	switch code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func backoffWait(attempt int) time.Duration {
	maxWait := 200 * time.Millisecond << (attempt - 1)
	if maxWait > time.Second {
		maxWait = time.Second
	}
	return time.Duration(mrand.IntN(int(maxWait/time.Millisecond))) * time.Millisecond
}

// Find tells whether PayFast holds a successful charge for this order.
func (p *PayFast) Find(ctx context.Context, orderID int64) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.base+"/v1/charges?order_id="+strconv.FormatInt(orderID, 10), nil)
	if err != nil {
		return false, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("payfast answered %d", resp.StatusCode)
	}
	var out struct {
		Charges []struct {
			Status string `json:"status"`
		} `json:"charges"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return false, err
	}
	for _, c := range out.Charges {
		if c.Status == "succeeded" {
			return true, nil
		}
	}
	return false, nil
}

func (p *PayFast) post(ctx context.Context, key string, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.base+"/v1/charges", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// refused means the connection was never made, so nothing was sent.
func refused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

func describe(code int, err error) string {
	var ne net.Error
	switch {
	case err != nil && errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	case err != nil && refused(err):
		return "refused"
	case err != nil:
		return "error"
	}
	return strconv.Itoa(code)
}

// newID returns a random UUID (version 4).
func newID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
