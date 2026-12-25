package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/naufalandya/saga-outbox-orchestrator/internal/fencing"
	"github.com/naufalandya/saga-outbox-orchestrator/internal/outbox"
)

// OrderInput is the business payload for the 4-step order fulfillment workflow.
type OrderInput struct {
	OrderID     string `json:"order_id"`
	CustomerID  string `json:"customer_id"`
	SKU         string `json:"sku"`
	Quantity    int    `json:"quantity"`
	AmountCents int64  `json:"amount_cents"`
}

// OrderFaults configures deterministic failure injection for testing and chaos sims.
type OrderFaults struct {
	FailStep          string
	FailError         error
	FailStepTransient map[string]int // fail named step for first N attempts, then succeed
}

// OrderWorkflow encapsulates the 4-step e-commerce order saga
// (ReserveInventory -> AuthorizePayment -> BookShipment -> ConfirmOrder)
// wired to a FencedStore and a Transactional Outbox Store.
type OrderWorkflow struct {
	FencedStore *fencing.FencedStore
	OutboxStore *outbox.Store
	Faults      OrderFaults

	mu                 sync.Mutex
	stepExecCounts     map[string]int
	compExecCounts     map[string]int
	transientRemaining map[string]int
}

// NewOrderWorkflow creates an OrderWorkflow backed by fencedStore and outboxStore.
func NewOrderWorkflow(fencedStore *fencing.FencedStore, outboxStore *outbox.Store, faults OrderFaults) *OrderWorkflow {
	rem := make(map[string]int, len(faults.FailStepTransient))
	for k, v := range faults.FailStepTransient {
		rem[k] = v
	}
	return &OrderWorkflow{
		FencedStore:        fencedStore,
		OutboxStore:        outboxStore,
		Faults:             faults,
		stepExecCounts:     make(map[string]int),
		compExecCounts:     make(map[string]int),
		transientRemaining: rem,
	}
}

// StepExecCount returns how many times a forward step executed.
func (w *OrderWorkflow) StepExecCount(step string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stepExecCounts[step]
}

// CompExecCount returns how many times a compensating action executed.
func (w *OrderWorkflow) CompExecCount(step string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.compExecCounts[step]
}

func (w *OrderWorkflow) checkFault(step string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if rem := w.transientRemaining[step]; rem > 0 {
		w.transientRemaining[step] = rem - 1
		return fmt.Errorf("transient downstream timeout in %s", step)
	}
	if w.Faults.FailStep == step {
		if w.Faults.FailError != nil {
			return w.Faults.FailError
		}
		return errors.New("permanent downstream failure in " + step)
	}
	return nil
}

// Definition builds the 4-step Saga Definition for order fulfillment.
func (w *OrderWorkflow) Definition() Definition {
	return Definition{
		Name: "order-fulfillment-v1",
		Steps: []Step{
			{
				Name:       "ReserveInventory",
				MaxRetries: 2,
				Execute:    w.reserveInventory,
				Compensate: w.releaseInventory,
			},
			{
				Name:       "AuthorizePayment",
				MaxRetries: 2,
				Execute:    w.authorizePayment,
				Compensate: w.refundPayment,
			},
			{
				Name:       "BookShipment",
				MaxRetries: 1,
				Execute:    w.bookShipment,
				Compensate: w.cancelShipment,
			},
			{
				Name:       "ConfirmOrder",
				MaxRetries: 1,
				Execute:    w.confirmOrder,
			},
		},
	}
}

func (w *OrderWorkflow) reserveInventory(_ context.Context, sc StepContext) (json.RawMessage, error) {
	w.mu.Lock()
	w.stepExecCounts["ReserveInventory"]++
	w.mu.Unlock()

	if err := w.checkFault("ReserveInventory"); err != nil {
		return nil, err
	}
	var in OrderInput
	if err := json.Unmarshal(sc.Input, &in); err != nil {
		return nil, err
	}
	res := map[string]any{
		"reservation_id": "res-" + in.OrderID,
		"sku":            in.SKU,
		"quantity":       in.Quantity,
		"status":         "RESERVED",
	}
	data, _ := json.Marshal(res)
	if err := w.FencedStore.Put(leaseResource(sc.SagaID), "inventory", sc.FencingToken, data); err != nil {
		return nil, err
	}
	return data, nil
}

func (w *OrderWorkflow) releaseInventory(_ context.Context, sc StepContext) error {
	w.mu.Lock()
	w.compExecCounts["ReserveInventory"]++
	w.mu.Unlock()

	data := []byte(`{"status":"RELEASED"}`)
	return w.FencedStore.Put(leaseResource(sc.SagaID), "inventory", sc.FencingToken, data)
}

func (w *OrderWorkflow) authorizePayment(_ context.Context, sc StepContext) (json.RawMessage, error) {
	w.mu.Lock()
	w.stepExecCounts["AuthorizePayment"]++
	w.mu.Unlock()

	if err := w.checkFault("AuthorizePayment"); err != nil {
		return nil, err
	}
	var in OrderInput
	if err := json.Unmarshal(sc.Input, &in); err != nil {
		return nil, err
	}
	res := map[string]any{
		"payment_id":   "pay-" + in.OrderID,
		"amount_cents": in.AmountCents,
		"status":       "AUTHORIZED",
	}
	data, _ := json.Marshal(res)
	if err := w.FencedStore.Put(leaseResource(sc.SagaID), "payment", sc.FencingToken, data); err != nil {
		return nil, err
	}
	return data, nil
}

func (w *OrderWorkflow) refundPayment(_ context.Context, sc StepContext) error {
	w.mu.Lock()
	w.compExecCounts["AuthorizePayment"]++
	w.mu.Unlock()

	data := []byte(`{"status":"REFUNDED"}`)
	return w.FencedStore.Put(leaseResource(sc.SagaID), "payment", sc.FencingToken, data)
}

func (w *OrderWorkflow) bookShipment(_ context.Context, sc StepContext) (json.RawMessage, error) {
	w.mu.Lock()
	w.stepExecCounts["BookShipment"]++
	w.mu.Unlock()

	if err := w.checkFault("BookShipment"); err != nil {
		return nil, err
	}
	var in OrderInput
	if err := json.Unmarshal(sc.Input, &in); err != nil {
		return nil, err
	}
	res := map[string]any{
		"shipment_id": "shp-" + in.OrderID,
		"carrier":     "FAST-EXPRESS",
		"status":      "BOOKED",
	}
	data, _ := json.Marshal(res)
	if err := w.FencedStore.Put(leaseResource(sc.SagaID), "shipment", sc.FencingToken, data); err != nil {
		return nil, err
	}
	return data, nil
}

func (w *OrderWorkflow) cancelShipment(_ context.Context, sc StepContext) error {
	w.mu.Lock()
	w.compExecCounts["BookShipment"]++
	w.mu.Unlock()

	data := []byte(`{"status":"CANCELLED"}`)
	return w.FencedStore.Put(leaseResource(sc.SagaID), "shipment", sc.FencingToken, data)
}

func (w *OrderWorkflow) confirmOrder(ctx context.Context, sc StepContext) (json.RawMessage, error) {
	w.mu.Lock()
	w.stepExecCounts["ConfirmOrder"]++
	w.mu.Unlock()

	if err := w.checkFault("ConfirmOrder"); err != nil {
		return nil, err
	}
	var in OrderInput
	if err := json.Unmarshal(sc.Input, &in); err != nil {
		return nil, err
	}
	orderDoc := map[string]any{
		"order_id":      in.OrderID,
		"customer_id":   in.CustomerID,
		"amount_cents":  in.AmountCents,
		"status":        "CONFIRMED",
		"fencing_token": sc.FencingToken,
	}
	data, _ := json.Marshal(orderDoc)

	// 1. Write final state through the fencing-token guard first.
	if err := w.FencedStore.Put(leaseResource(sc.SagaID), "order", sc.FencingToken, data); err != nil {
		return nil, err
	}

	// 2. Atomically commit order state + domain event into the transactional outbox.
	if w.OutboxStore != nil {
		err := w.OutboxStore.CommitTx(ctx, func(tx *outbox.Tx) error {
			tx.PutState("order:"+in.OrderID, data)
			return tx.AppendEvent(outbox.Event{
				ID:            "ev-order-confirmed-" + in.OrderID,
				AggregateType: "order",
				AggregateID:   in.OrderID,
				EventType:     "order.confirmed",
				Topic:         "orders",
				Payload:       data,
				FencingToken:  sc.FencingToken,
			})
		})
		if err != nil {
			return nil, err
		}
	}
	return data, nil
}
