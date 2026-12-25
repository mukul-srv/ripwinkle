// Command order is a saga: it reserves stock, charges a card and ships. If a
// later step fails or the run is cancelled, the earlier ones are undone.
//
//	stepwell serve -dsn "$STEPWELL_DSN"
//	STEPWELL_DSN=... go run ./examples/order "1 Main St"
//	STEPWELL_DSN=... go run ./examples/order ""   # cannot ship: refund, restock
package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	stepwell "github.com/mukul-srv/stepwell/sdk"
)

// Order is the input of the workflow.
type Order struct {
	Item     string `json:"item"`
	Quantity int    `json:"quantity"`
	Address  string `json:"address"`
}

// Receipt is its output.
type Receipt struct {
	Item     string `json:"item"`
	Quantity int    `json:"quantity"`
	Cents    int    `json:"cents"`
}

// Schema has the tables of the shop, and those of the card and shipping
// companies, which are other systems in real life.
const Schema = stepwell.EffectsSchema + `;
CREATE TABLE IF NOT EXISTS stock (item text PRIMARY KEY, cents int NOT NULL, quantity int NOT NULL CHECK (quantity >= 0));
CREATE TABLE IF NOT EXISTS reservations (order_id text PRIMARY KEY, item text NOT NULL, quantity int NOT NULL);
CREATE TABLE IF NOT EXISTS charges (key text PRIMARY KEY, order_id text NOT NULL, cents int NOT NULL, refunded boolean NOT NULL DEFAULT false);
CREATE TABLE IF NOT EXISTS shipments (key text PRIMARY KEY, order_id text NOT NULL, address text NOT NULL, recalled boolean NOT NULL DEFAULT false);
INSERT INTO stock VALUES ('lamp', 1250, 100) ON CONFLICT DO NOTHING`

type shop struct{ db *pgxpool.Pool }

type items struct {
	Order    string `json:"order"`
	Item     string `json:"item"`
	Quantity int    `json:"quantity"`
}

type payment struct {
	Order string `json:"order"`
	Cents int    `json:"cents"`
}

type parcel struct {
	Order   string `json:"order"`
	Address string `json:"address"`
}

func (s shop) order(c *stepwell.Context, o Order) (Receipt, error) {
	if o.Quantity <= 0 {
		return Receipt{}, errors.New("the quantity must be positive")
	}
	cents, err := stepwell.Step(c, "quote", o, s.quote, stepwell.ReadOnly())
	if err != nil {
		return Receipt{}, err
	}
	// all in our own database: exactly once, without a key
	id := c.RunID()
	reserved := items{id, o.Item, o.Quantity}
	if _, err := stepwell.TxStep(c, s.db, "reserve", reserved, reserve, stepwell.WithCompensation(s.restock(reserved))); err != nil {
		return Receipt{}, err
	}
	// other systems: the key makes a repeated call harmless
	if _, err := stepwell.Step(c, "charge", payment{id, cents}, s.charge, stepwell.WithCompensation(s.refund(id))); err != nil {
		return Receipt{}, err
	}
	if _, err := stepwell.Step(c, "ship", parcel{id, o.Address}, s.ship, stepwell.WithCompensation(s.recall(id))); err != nil {
		return Receipt{}, err
	}
	return Receipt{o.Item, o.Quantity, cents}, nil
}

func (s shop) quote(ctx context.Context, o Order) (cents int, err error) {
	err = s.db.QueryRow(ctx, `SELECT cents * $2 FROM stock WHERE item = $1`, o.Item, o.Quantity).Scan(&cents)
	if errors.Is(err, pgx.ErrNoRows) {
		err = stepwell.Permanent(fmt.Errorf("no item %q", o.Item))
	}
	return cents, err
}

// none is the result of a step that is run for its effect only.
type none = struct{}

func reserve(ctx context.Context, tx pgx.Tx, i items) (none, error) {
	if _, err := tx.Exec(ctx, `INSERT INTO reservations VALUES ($1, $2, $3)`, i.Order, i.Item, i.Quantity); err != nil {
		return none{}, err
	}
	tag, err := tx.Exec(ctx, `UPDATE stock SET quantity = quantity - $2 WHERE item = $1 AND quantity >= $2`, i.Item, i.Quantity)
	if err == nil && tag.RowsAffected() == 0 {
		err = stepwell.Permanent(fmt.Errorf("%q is sold out", i.Item))
	}
	return none{}, err
}

// A compensation also runs when a crash hid whether the step had its effect. So
// these ignore the result, which is nil then, and look the effect up by order.

func (s shop) restock(i items) func(context.Context, *none) error {
	return func(ctx context.Context, _ *none) error {
		_, err := stepwell.Tx(ctx, s.db, func(tx pgx.Tx) (none, error) {
			// without a reservation, an empty one keeps a late attempt out
			if _, err := tx.Exec(ctx, `INSERT INTO reservations VALUES ($1, $2, 0) ON CONFLICT DO NOTHING`, i.Order, i.Item); err != nil {
				return none{}, err
			}
			_, err := tx.Exec(ctx, `UPDATE stock SET quantity = stock.quantity + r.quantity
				FROM reservations r WHERE r.order_id = $1 AND r.item = stock.item`, i.Order)
			return none{}, err
		})
		return err
	}
}

// shortcut: a charge or parcel that is still on its way when the worker dies can
// arrive after its undo; a real provider must refuse it for a cancelled order

func (s shop) charge(ctx context.Context, p payment) (none, error) {
	_, err := s.db.Exec(ctx, `INSERT INTO charges VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, stepwell.Key(ctx), p.Order, p.Cents)
	return none{}, err
}

func (s shop) refund(order string) func(context.Context, *none) error {
	return func(ctx context.Context, _ *none) error {
		_, err := s.db.Exec(ctx, `UPDATE charges SET refunded = true WHERE order_id = $1`, order)
		return err
	}
}

func (s shop) ship(ctx context.Context, p parcel) (none, error) {
	if p.Address == "" {
		return none{}, stepwell.Permanent(errors.New("no address to ship to"))
	}
	_, err := s.db.Exec(ctx, `INSERT INTO shipments VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, stepwell.Key(ctx), p.Order, p.Address)
	return none{}, err
}

func (s shop) recall(order string) func(context.Context, *none) error {
	return func(ctx context.Context, _ *none) error {
		_, err := s.db.Exec(ctx, `UPDATE shipments SET recalled = true WHERE order_id = $1`, order)
		return err
	}
}
