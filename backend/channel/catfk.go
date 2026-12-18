package channel

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/catfk"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

func validateCatfkBinding(link, contact string) error {
	if len(contact) > 256 || strings.ContainsAny(contact, "\r\n\x00") {
		return errors.New("invalid Catfk purchase contact")
	}
	if strings.TrimSpace(link) == "" {
		return nil
	}
	if _, err := catfk.ParseStore(link); err != nil {
		return err
	}
	if strings.TrimSpace(contact) == "" || len(contact) > 256 || strings.ContainsAny(contact, "\r\n\x00") {
		return errors.New("Catfk requires a purchase contact (email or phone)")
	}
	return nil
}

type CatfkQuote struct {
	AmountCents   int64  `json:"amount_cents"`
	PaymentMethod string `json:"payment_method"`
}

type CatfkPurchaseInput struct {
	ID            string `json:"id"`
	GoodsKey      string `json:"goods_key"`
	AmountCents   int64  `json:"amount_cents"`
	PaymentMethod string `json:"payment_method"`
}

type CatfkQR struct {
	QRCode        string    `json:"qr_code"`
	ExpiresAt     time.Time `json:"expires_at"`
	PaymentMethod string    `json:"payment_method"`
}

func (s *Service) CatfkProducts(ctx context.Context, id uint) ([]catfk.Product, error) {
	account, err := s.Channels.FindByID(id)
	if err != nil {
		return nil, err
	}
	store, err := catfk.ParseStore(account.CatfkURL)
	if err != nil {
		return nil, err
	}
	return s.catfkClient.Products(ctx, store)
}

func (s *Service) CatfkProductQuote(ctx context.Context, id uint, key string) (*CatfkQuote, error) {
	account, err := s.Channels.FindByID(id)
	if err != nil {
		return nil, err
	}
	store, err := catfk.ParseStore(account.CatfkURL)
	if err != nil {
		return nil, err
	}
	products, err := s.catfkClient.Products(ctx, store)
	if err != nil {
		return nil, err
	}
	for _, product := range products {
		if product.Key == key && product.Extend.Stock > 0 {
			quote, err := s.catfkClient.Quote(ctx, store, key)
			return &CatfkQuote{AmountCents: quote.AmountCents, PaymentMethod: quote.PaymentMethod}, err
		}
	}
	return nil, errors.New("Catfk product unavailable in this upstream's bound store")
}

func (s *Service) LatestCatfkOrder(ctx context.Context, id uint) (*storage.CatfkOrder, error) {
	return s.Channels.LatestCatfkOrder(ctx, id)
}

func (s *Service) CreateCatfkOrder(ctx context.Context, id uint, in CatfkPurchaseInput) (*storage.CatfkOrder, error) {
	// Older clients only supported Alipay. An omitted method must not silently
	// opt an old client into a different payment flow.
	if in.PaymentMethod == "" {
		in.PaymentMethod = "AlipayPc"
	}
	if in.PaymentMethod != "AlipayPc" && in.PaymentMethod != "WeixinJspay" {
		return nil, errors.New("unsupported Catfk payment method")
	}
	parsed, err := uuid.Parse(in.ID)
	if err != nil || parsed.String() != in.ID {
		return nil, errors.New("a canonical UUID purchase ID is required")
	}
	existing, err := s.Channels.CatfkOrder(ctx, id, in.ID)
	if err == nil {
		if existing.GoodsKey != in.GoodsKey || existing.AmountCents != in.AmountCents || existing.PaymentMethod != in.PaymentMethod {
			return nil, errors.New("purchase ID reused with different details")
		}
		return existing, nil // Never repeat merchant order creation, including unknown outcomes.
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	account, err := s.Channels.FindByID(id)
	if err != nil {
		return nil, err
	}
	if err := validateCatfkBinding(account.CatfkURL, account.CatfkContact); err != nil {
		return nil, err
	}
	store, err := catfk.ParseStore(account.CatfkURL)
	if err != nil {
		return nil, err
	}
	products, err := s.catfkClient.Products(ctx, store)
	if err != nil {
		return nil, err
	}
	var selected *catfk.Product
	for i := range products {
		if products[i].Key == in.GoodsKey && products[i].Extend.Stock > 0 {
			selected = &products[i]
			break
		}
	}
	if selected == nil {
		return nil, errors.New("Catfk product unavailable in this upstream's bound store")
	}
	quote, err := s.catfkClient.Quote(ctx, store, selected.Key)
	if err != nil {
		return nil, err
	}
	if quote.AmountCents != in.AmountCents || quote.PaymentMethod != in.PaymentMethod {
		return nil, errors.New("Catfk price or payment method changed; reload the quote before purchasing")
	}
	// Check upstream login before buying a code. Account credentials stay local
	// and are never included in Catfk requests.
	resolved, err := s.Resolve(ctx, account)
	if err != nil {
		return nil, err
	}
	conn, err := connector.For(connector.ChannelType(account.Type))
	if err != nil {
		return nil, err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	session, err := s.EnsureSession(ctx, account, resolved, conn)
	if err != nil {
		return nil, errors.New("upstream login failed; repair its credentials before purchasing")
	}
	order := &storage.CatfkOrder{ID: in.ID, ChannelID: id, ActiveChannel: &id, GoodsKey: selected.Key, GoodsName: selected.Name, AmountCents: quote.AmountCents, PaymentMethod: quote.PaymentMethod, StoreURL: account.CatfkURL, Contact: account.CatfkContact, AccountSite: account.SiteURL, AccountUser: account.Username, AccountType: account.Type, AccountUserID: session.UserID, State: "creating"}
	if err := s.Channels.ReserveCatfkOrder(ctx, account, order); err != nil {
		// Concurrent identical requests may both complete preflight. Only the
		// winner reserves the journal and makes the non-idempotent HTTP call.
		if saved, readErr := s.Channels.CatfkOrder(ctx, id, in.ID); readErr == nil && saved.GoodsKey == in.GoodsKey && saved.AmountCents == in.AmountCents && saved.PaymentMethod == in.PaymentMethod {
			return saved, nil
		}
		return nil, errors.New("an unfinished Catfk purchase already exists; reload its status")
	}
	checkout, err := s.catfkClient.Create(ctx, selected.Key, account.CatfkContact, quote.ChannelID)
	// The request context can be cancelled after merchant acceptance. Journal
	// the outcome independently so closing the dialog cannot lose the order.
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	state := "pending"
	if err != nil {
		state = "uncertain"
	}
	if checkoutAmount, amountErr := catfk.Cents(checkout.Amount); amountErr != nil || checkoutAmount != quote.AmountCents {
		state = "uncertain"
	}
	fields := map[string]any{"trade_no": checkout.TradeNo}
	if checkout.TradeNo != "" {
		fields["merchant_order"] = checkout.TradeNo
	}
	_, saveErr := s.Channels.TransitionCatfkOrder(saveCtx, id, in.ID, "creating", state, fields)
	if saveErr != nil {
		return nil, errors.New("Catfk order persistence failed; do not place another purchase")
	}
	return s.Channels.CatfkOrder(saveCtx, id, in.ID)
}

func (s *Service) CatfkOrderQR(ctx context.Context, id uint, orderID string) (*CatfkQR, error) {
	order, err := s.Channels.CatfkOrder(ctx, id, orderID)
	if err != nil {
		return nil, err
	}
	if order.State != "pending" {
		return nil, errors.New("this Catfk order is not awaiting payment")
	}
	if order.PaymentMethod != "AlipayPc" && order.PaymentMethod != "WeixinJspay" {
		return nil, errors.New("unsupported Catfk payment method")
	}
	paid, err := s.catfkClient.Paid(ctx, order.TradeNo)
	if err != nil {
		return nil, err
	}
	if paid {
		return nil, errors.New("Catfk order is paid; check its delivery status")
	}
	if order.PaymentMethod == "WeixinJspay" {
		cashier, err := catfk.CashierURL(order.TradeNo)
		if err != nil {
			return nil, err
		}
		return &CatfkQR{QRCode: cashier, ExpiresAt: time.Now().UTC().Add(90 * time.Second), PaymentMethod: order.PaymentMethod}, nil
	}
	qr, err := s.catfkClient.QR(ctx, order.TradeNo, order.AmountCents)
	if err != nil {
		return nil, err
	}
	return &CatfkQR{QRCode: qr, ExpiresAt: time.Now().UTC().Add(90 * time.Second), PaymentMethod: order.PaymentMethod}, nil
}

func (s *Service) PollCatfkOrder(ctx context.Context, id uint, orderID string) (*storage.CatfkOrder, error) {
	order, err := s.Channels.CatfkOrder(ctx, id, orderID)
	if err != nil {
		return nil, err
	}
	if order.State != "pending" && order.State != "paid" {
		return order, nil
	}
	if order.State == "pending" {
		paid, err := s.catfkClient.Paid(ctx, order.TradeNo)
		if err != nil {
			return nil, err
		}
		if !paid {
			return order, nil
		}
		if _, err := s.Channels.TransitionCatfkOrder(ctx, id, orderID, "pending", "paid", nil); err != nil {
			return nil, err
		}
		order, err = s.Channels.CatfkOrder(ctx, id, orderID)
		if err != nil {
			return nil, err
		}
		if order.State != "paid" {
			return order, nil
		}
	}
	delivery, err := s.catfkClient.Delivery(ctx, order.TradeNo)
	if err != nil {
		return nil, err
	}
	// Payment may precede fulfilment: leave it pollable without buying again.
	if delivery.Sendout == 0 {
		return order, nil
	}
	amount, amountErr := catfk.Cents(delivery.Amount)
	if delivery.TradeNo != order.TradeNo || delivery.Goods.Key != order.GoodsKey || amountErr != nil || amount != order.AmountCents || delivery.Status != 1 || delivery.Sendout != 1 || delivery.Quantity != 1 || len(delivery.Response.Cards) != 1 || strings.TrimSpace(delivery.Response.Cards[0]) == "" {
		return nil, errors.New("Catfk delivery does not match the purchased product and amount")
	}
	code := strings.TrimSpace(delivery.Response.Cards[0])
	if len(code) > 4096 {
		return nil, errors.New("invalid Catfk delivered code length")
	}
	encrypted, err := s.Cipher.Encrypt(code)
	if err != nil {
		return nil, err
	}
	if _, err := s.Channels.TransitionCatfkOrder(ctx, id, orderID, "paid", "paid", map[string]any{"code_cipher": encrypted}); err != nil {
		return nil, err
	}
	account, err := s.Channels.FindByID(id)
	if err != nil {
		return nil, err
	}
	if account.SiteURL != order.AccountSite || account.Username != order.AccountUser || account.Type != order.AccountType {
		return nil, errors.New("Catfk upstream account changed; manual verification required")
	}
	resolved, err := s.Resolve(ctx, account)
	if err != nil {
		return nil, err
	}
	conn, err := connector.For(connector.ChannelType(account.Type))
	if err != nil {
		return nil, err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	session, err := s.EnsureSession(ctx, account, resolved, conn)
	if err != nil {
		return nil, errors.New("upstream login failed; purchase remains paid and can be resumed")
	}
	if session.UserID != order.AccountUserID {
		return nil, errors.New("upstream login identity changed; manual verification required")
	}
	claimed, err := s.Channels.TransitionCatfkOrder(ctx, id, orderID, "paid", "redeeming", map[string]any{"code_cipher": encrypted})
	if err != nil {
		return nil, err
	}
	if !claimed {
		return s.Channels.CatfkOrder(ctx, id, orderID)
	}
	// Reuse the existing connector redemption and balance refresh. Even if a
	// timeout looks like a failure, never submit this delivered code again.
	_, redeemErr := s.RedeemCode(ctx, id, code)
	state := "completed"
	if redeemErr != nil {
		state = "uncertain"
	}
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if _, err := s.Channels.TransitionCatfkOrder(saveCtx, id, orderID, "redeeming", state, nil); err != nil {
		return nil, errors.New("Catfk redemption journal update failed; manual verification required")
	}
	return s.Channels.CatfkOrder(saveCtx, id, orderID)
}

func (s *Service) RevealCatfkCode(ctx context.Context, id uint, orderID string) (string, error) {
	order, err := s.Channels.CatfkOrder(ctx, id, orderID)
	if err != nil {
		return "", err
	}
	if order.State == "paid" && order.CodeCipher != "" {
		claimed, err := s.Channels.TransitionCatfkOrder(ctx, id, orderID, "paid", "uncertain", nil)
		if err != nil {
			return "", err
		}
		if !claimed {
			return "", errors.New("redemption is already running; check its status first")
		}
		order.State = "uncertain"
	}
	if order.State != "uncertain" && order.State != "redeeming" {
		return "", errors.New("manual recovery is only available for an uncertain redemption")
	}
	if order.State == "redeeming" && time.Since(order.UpdatedAt) < 10*time.Minute {
		return "", errors.New("redemption is still running; wait before manual recovery")
	}
	if order.CodeCipher == "" {
		return "", errors.New("no delivered code is saved; check the merchant using the purchase contact")
	}
	return s.Cipher.Decrypt(order.CodeCipher)
}

// ResolveCatfkOrder is an explicit operator acknowledgement AFTER checking the
// merchant/upstream manually. It never submits an order or redemption again.
func (s *Service) ResolveCatfkOrder(ctx context.Context, id uint, orderID string, confirmedUnpaid bool) (*storage.CatfkOrder, error) {
	order, err := s.Channels.CatfkOrder(ctx, id, orderID)
	if err != nil {
		return nil, err
	}
	if confirmedUnpaid && order.State != "pending" {
		return nil, errors.New("only pending Catfk purchases can be confirmed unpaid")
	}
	if order.State != "uncertain" && order.State != "creating" && order.State != "redeeming" && order.State != "paid" && order.State != "pending" {
		return nil, errors.New("only uncertain Catfk purchases can be manually resolved")
	}
	if (order.State == "creating" || order.State == "redeeming") && time.Since(order.UpdatedAt) < 10*time.Minute {
		return nil, errors.New("Catfk operation may still be running; wait before manual verification")
	}
	if order.State == "pending" {
		if time.Since(order.CreatedAt) < 10*time.Minute {
			return nil, errors.New("wait before manually closing an unpaid purchase")
		}
		if order.CodeCipher != "" {
			return nil, errors.New("Catfk purchase has a delivered code; verify its redemption before closing")
		}
		paid, err := s.catfkClient.Paid(ctx, order.TradeNo)
		// A stale merchant order may no longer be queryable. Only an explicit
		// unpaid acknowledgement permits releasing that local block on failure;
		// ordinary recovery and successful paid responses remain protected.
		if err != nil && !confirmedUnpaid {
			return nil, err
		}
		if paid {
			return nil, errors.New("Catfk purchase is paid; resume its delivery before closing")
		}
	}
	_, err = s.Channels.TransitionCatfkOrder(ctx, id, orderID, order.State, "resolved", map[string]any{"active_channel": nil, "code_cipher": ""})
	if err != nil {
		return nil, err
	}
	return s.Channels.CatfkOrder(ctx, id, orderID)
}
