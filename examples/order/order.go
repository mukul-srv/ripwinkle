// Command order is a saga: it reserves stock, charges a card and ships. If a
// later step fails or the run is cancelled, the earlier ones are undone.
//
//	ripwinkle serve -dsn "$RIPWINKLE_DSN"
//	RIPWINKLE_DSN=... go run ./examples/order "1 Main St"
//	RIPWINKLE_DSN=... go run ./examples/order ""   # cannot ship: refund, restock
package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	ripwinkle "github.com/mukul-srv/ripwinkle/sdk"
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
const Schema = ripwinkle.EffectsSchema + `;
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

func (s shop) order(c *ripwinkle.Context, o Order) (Receipt, error) {
	if o.Quantity <= 0 {
		return Receipt{}, errors.New("the quantity must be positive")
	}
	cents, err := ripwinkle.Step(c, "quote", o, s.quote, ripwinkle.ReadOnly())
	if err != nil {
		return Receipt{}, err
	}
	// all in our own database: exactly once, without a key
	id := c.RunID()
	reserved := items{id, o.Item, o.Quantity}
	if _, err := ripwinkle.TxStep(c, s.db, "reserve", reserved, reserve, ripwinkle.WithCompensation(s.restock(reserved))); err != nil {
		return Receipt{}, err
	}
	// other systems: the key makes a repeated call harmless
	if _, err := ripwinkle.Step(c, "charge", payment{id, cents}, s.charge, ripwinkle.WithCompensation(s.refund(id))); err != nil {
		return Receipt{}, err
	}
	if _, err := ripwinkle.Step(c, "ship", parcel{id, o.Address}, s.ship, ripwinkle.WithCompensation(s.recall(id))); err != nil {
		return Receipt{}, err
	}
	return Receipt{o.Item, o.Quantity, cents}, nil
}

func (s shop) quote(ctx context.Context, o Order) (cents int, err error) {
	err = s.db.QueryRow(ctx, `SELECT cents * $2 FROM stock WHERE item = $1`, o.Item, o.Quantity).Scan(&cents)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ripwinkle.Permanent(fmt.Errorf("no item %q", o.Item))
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
		err = ripwinkle.Permanent(fmt.Errorf("%q is sold out", i.Item))
	}
	return none{}, err
}

// A compensation also runs when a crash hid whether the step had its effect, and
// the effect may even come later. So these ignore the result, which is nil then,
// and leave something behind that keeps a late attempt out.

func (s shop) restock(i items) func(context.Context, *none) error {
	return func(ctx context.Context, _ *none) error {
		_, err := ripwinkle.Tx(ctx, s.db, func(tx pgx.Tx) (none, error) {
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

func (s shop) charge(ctx context.Context, p payment) (none, error) {
	_, err := s.db.Exec(ctx, `INSERT INTO charges VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, ripwinkle.Key(ctx), p.Order, p.Cents)
	return none{}, err
}

func (s shop) refund(order string) func(context.Context, *none) error {
	return func(ctx context.Context, _ *none) error {
		_, err := s.db.Exec(ctx, `INSERT INTO charges VALUES ($1, $2, 0, true)
			ON CONFLICT (key) DO UPDATE SET refunded = true`, ripwinkle.StepKey(ctx), order)
		return err
	}
}

func (s shop) ship(ctx context.Context, p parcel) (none, error) {
	if p.Address == "" {
		return none{}, ripwinkle.Permanent(errors.New("no address to ship to"))
	}
	_, err := s.db.Exec(ctx, `INSERT INTO shipments VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, ripwinkle.Key(ctx), p.Order, p.Address)
	return none{}, err
}

func (s shop) recall(order string) func(context.Context, *none) error {
	return func(ctx context.Context, _ *none) error {
		_, err := s.db.Exec(ctx, `INSERT INTO shipments VALUES ($1, $2, '', true)
			ON CONFLICT (key) DO UPDATE SET recalled = true`, ripwinkle.StepKey(ctx), order)
		return err
	}
}
