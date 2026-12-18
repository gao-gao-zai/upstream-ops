package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/catfk"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type catfkHTTPFixture struct {
	orders            atomic.Int32
	paid              atomic.Bool
	wrongAmount       bool
	createFailure     bool
	queryFailure      bool
	cancelAfterCreate context.CancelFunc
	qrSubmissions     atomic.Int32
	externalRedirect  bool
	unsafeQR          bool
	paginated         bool
	goodsPages        atomic.Int32
	wholeShop         bool
	paymentChannels   string
	expectedChannel   int
	cashierVisits     atomic.Int32
}

func (f *catfkHTTPFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	// Only synthetic codes/credentials exist in this fixture. Production URLs
	// reach this transport without any real checkout or network side effect.
	data := `{"code":1,"data":null}`
	status := http.StatusOK
	headers := http.Header{}
	switch req.URL.Path {
	case "/shopApi/Shop/categoryList":
		data = `{"code":1,"data":[{"id":9632}]}`
		if f.wholeShop {
			data = `{"code":1,"data":[{"id":9632,"category_key":"FIRST"},{"id":9999,"category_key":"SECOND"}]}`
		}
	case "/shopApi/Shop/goodsList":
		f.goodsPages.Add(1)
		data = `{"code":1,"data":{"total":1,"list":[{"goods_key":"card50","goods_type":"card","name":"50 CNY","price":50,"extend":{"stock_count":9}}]}}`
		if f.paginated {
			data = fmt.Sprintf(`{"code":1,"data":{"total":2,"list":[{"goods_key":"card%d","goods_type":"card","name":"50 CNY","price":50,"extend":{"stock_count":9}}]}}`, f.goodsPages.Load())
		}
		if f.wholeShop {
			var input struct {
				Token      string `json:"token"`
				CategoryID int    `json:"category_id"`
			}
			if err := json.NewDecoder(req.Body).Decode(&input); err != nil || input.Token != "STORE" {
				return nil, errors.New("unexpected fixture store")
			}
			first := `{"goods_key":"card10","goods_type":"card","name":"10 CNY","price":10,"extend":{"stock_count":9}}`
			second := `{"goods_key":"card50","goods_type":"card","name":"50 CNY","price":50,"extend":{"stock_count":9}}`
			switch input.CategoryID {
			case 0:
				data = `{"code":1,"data":{"total":2,"list":[` + first + `,` + second + `]}}`
			case 9632:
				data = `{"code":1,"data":{"total":1,"list":[` + first + `]}}`
			case 9999:
				data = `{"code":1,"data":{"total":1,"list":[` + second + `]}}`
			default:
				return nil, errors.New("unexpected fixture category")
			}
		}
	case "/shopApi/Shop/getUserChannel":
		data = `{"code":1,"data":[{"id":1,"code":"AlipayPc","status":1,"custom_status":1}]}`
		if f.paymentChannels != "" {
			data = `{"code":1,"data":` + f.paymentChannels + `}`
		}
	case "/shopApi/Shop/getGoodsPrice":
		if f.expectedChannel > 0 {
			var input struct {
				ChannelID int `json:"channel_id"`
			}
			if err := json.NewDecoder(req.Body).Decode(&input); err != nil || input.ChannelID != f.expectedChannel {
				return nil, errors.New("unexpected quoted payment channel")
			}
		}
		data = `{"code":1,"data":{"total_amount":50}}`
	case "/shopApi/Pay/order":
		if f.expectedChannel > 0 {
			var input struct {
				ChannelID int `json:"channel_id"`
			}
			if err := json.NewDecoder(req.Body).Decode(&input); err != nil || input.ChannelID != f.expectedChannel {
				return nil, errors.New("unexpected purchased payment channel")
			}
		}
		f.orders.Add(1)
		if f.createFailure {
			return nil, errors.New("synthetic network timeout")
		}
		if f.cancelAfterCreate != nil {
			f.cancelAfterCreate()
		}
		data = `{"code":1,"data":{"trade_no":"CATTEST50","total_amount":50,"payurl":"https://catfk.com/shopApi/Pay/payment?trade_no=CATTEST50"}}`
	case "/shopApi/Pay/query":
		if f.queryFailure {
			return nil, errors.New("synthetic expired order query failure")
		}
		if !f.paid.Load() {
			data = `{"code":0,"msg":"not pay","data":null}`
		}
	case "/shopApi/Order/info":
		amount := 50
		if f.wrongAmount {
			amount = 100
		}
		data = fmt.Sprintf(`{"code":1,"data":{"trade_no":"CATTEST50","total_amount":%d,"quantity":1,"status":1,"sendout":1,"goods":{"goods_key":"card50"},"response":{"cards":["synthetic-recharge-code"]}}}`, amount)
	case "/shopApi/Pay/payment":
		f.cashierVisits.Add(1)
		data = `<form action="https://openapi.alipay.com/gateway.do?_input_charset=utf-8" method="post"><input name="biz_content" value="{&quot;out_trade_no&quot;:&quot;CATTEST50&quot;,&quot;total_amount&quot;:&quot;50.00&quot;}"><input name="method" value="alipay.trade.page.pay"><input name="sign" value="synthetic-signed-form"></form>`
	case "/gateway.do":
		body, _ := io.ReadAll(req.Body)
		if !strings.Contains(string(body), "sign=synthetic-signed-form") {
			return nil, errors.New("signed fields were changed")
		}
		f.qrSubmissions.Add(1)
		status = http.StatusFound
		headers.Set("Location", "https://excashier.alipay.com/standard/auth.htm?payOrderId=synthetic")
		if f.externalRedirect {
			headers.Set("Location", "https://127.0.0.1/private")
		}
	case "/standard/auth.htm":
		data = `<input name="qrCode" value="https://qr.alipay.com/synthetic-code">`
		if f.unsafeQR {
			data = `<input name="qrCode" value="javascript:synthetic">`
		}
	default:
		return nil, errors.New("unexpected fixture URL")
	}
	return &http.Response{StatusCode: status, Header: headers, Body: io.NopCloser(strings.NewReader(data)), Request: req}, nil
}

type catfkConnectorFixture struct {
	connector.Connector
	redeems atomic.Int32
	err     error
}

func (f *catfkConnectorFixture) CheckAuth(context.Context, *connector.Channel, *connector.AuthSession) error {
	return nil
}
func (f *catfkConnectorFixture) RedeemCode(_ context.Context, _ *connector.Channel, _ *connector.AuthSession, code string) (*connector.RedeemResult, error) {
	if code != "synthetic-recharge-code" {
		return nil, errors.New("wrong delivered code")
	}
	f.redeems.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	balance := 63.0
	return &connector.RedeemResult{Type: "balance", NewBalance: &balance}, nil
}

func catfkServiceFixture(t *testing.T) (*Service, *storage.Channel, *catfkHTTPFixture, *catfkConnectorFixture) {
	t.Helper()
	svc, cipher := testService(t)
	httpFixture := &catfkHTTPFixture{}
	client := catfk.New()
	client.HTTP.Transport = httpFixture
	svc.catfkClient = client
	upstream := &catfkConnectorFixture{}
	typeName := connector.ChannelType("catfk_test_" + uuid.NewString())
	connector.Register(typeName, func() connector.Connector { return upstream })
	password, err := cipher.Encrypt("synthetic-only-password")
	require.NoError(t, err)
	account := &storage.Channel{Name: "Catfk test", Type: storage.ChannelType(typeName), SiteURL: "https://upstream.example.test", Username: "synthetic-account", CredentialMode: storage.CredentialModePassword, PasswordCipher: password, CatfkURL: "https://catfk.com/shop/STORE/CATEGORY", CatfkContact: "synthetic@example.test"}
	require.NoError(t, svc.Channels.Create(account))
	expires := time.Now().Add(time.Hour)
	require.NoError(t, svc.AuthSessions.Upsert(&storage.AuthSession{ChannelID: account.ID, UserID: "7", ExpiresAt: &expires}))
	return svc, account, httpFixture, upstream
}

func TestCatfkPurchaseAndRedemption(t *testing.T) {
	ctx := context.Background()
	t.Run("WeChat cashier survives restart and redeems exactly once", func(t *testing.T) {
		svc, account, merchant, upstream := catfkServiceFixture(t)
		merchant.paymentChannels = `[{"id":5,"code":"WeixinJspay","status":1,"custom_status":1}]`
		merchant.expectedChannel = 5
		quote, err := svc.CatfkProductQuote(ctx, account.ID, "card50")
		require.NoError(t, err)
		assert.Equal(t, "WeixinJspay", quote.PaymentMethod)
		assert.EqualValues(t, 5000, quote.AmountCents)
		input := CatfkPurchaseInput{ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 5000, PaymentMethod: quote.PaymentMethod}
		order, err := svc.CreateCatfkOrder(ctx, account.ID, input)
		require.NoError(t, err)
		assert.Equal(t, "WeixinJspay", order.PaymentMethod)
		restarted := NewService(svc.Channels, svc.AuthSessions, svc.Captchas, svc.Rates, svc.MonitorLogs, svc.Cipher)
		restarted.catfkClient = svc.catfkClient
		for range 2 {
			qr, err := restarted.CatfkOrderQR(ctx, account.ID, order.ID)
			require.NoError(t, err)
			assert.Equal(t, "https://catfk.com/shopApi/Pay/payment?trade_no=CATTEST50", qr.QRCode)
			assert.Equal(t, "WeixinJspay", qr.PaymentMethod)
		}
		assert.Zero(t, merchant.cashierVisits.Load(), "server never initializes the WeChat cashier")
		assert.Zero(t, merchant.qrSubmissions.Load(), "WeChat never submits an Alipay form")
		_, err = restarted.CreateCatfkOrder(ctx, account.ID, input)
		require.NoError(t, err)
		changed := input
		changed.PaymentMethod = "AlipayPc"
		_, err = restarted.CreateCatfkOrder(ctx, account.ID, changed)
		require.Error(t, err, "purchase ID cannot change payment method")
		assert.EqualValues(t, 1, merchant.orders.Load())
		merchant.paid.Store(true)
		for range 2 {
			order, err = restarted.PollCatfkOrder(ctx, account.ID, input.ID)
			require.NoError(t, err)
			assert.Equal(t, "completed", order.State)
		}
		assert.EqualValues(t, 1, upstream.redeems.Load())
	})
	t.Run("payment method changes and old clients cannot silently buy with WeChat", func(t *testing.T) {
		svc, account, merchant, _ := catfkServiceFixture(t)
		quote, err := svc.CatfkProductQuote(ctx, account.ID, "card50")
		require.NoError(t, err)
		merchant.paymentChannels = `[{"id":5,"code":"WeixinJspay","status":1,"custom_status":1}]`
		for _, method := range []string{"", quote.PaymentMethod, "unknown"} {
			_, err := svc.CreateCatfkOrder(ctx, account.ID, CatfkPurchaseInput{ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 5000, PaymentMethod: method})
			require.Error(t, err)
		}
		assert.Zero(t, merchant.orders.Load())
	})
	t.Run("disabled and unknown payment channels cannot be quoted", func(t *testing.T) {
		svc, account, merchant, _ := catfkServiceFixture(t)
		merchant.paymentChannels = `[{"id":1,"code":"AlipayPc","status":0,"custom_status":1},{"id":5,"code":"WeixinJspay","status":1,"custom_status":0},{"id":6,"code":"unknown","status":1,"custom_status":1}]`
		_, err := svc.CatfkProductQuote(ctx, account.ID, "card50")
		require.ErrorContains(t, err, "supported payment channel unavailable")
		assert.Zero(t, merchant.orders.Load())
	})
	t.Run("Alipay remains preferred when both supported methods are enabled", func(t *testing.T) {
		svc, account, merchant, _ := catfkServiceFixture(t)
		merchant.paymentChannels = `[{"id":5,"code":"WeixinJspay","status":1,"custom_status":1},{"id":1,"code":"AlipayPc","status":1,"custom_status":1}]`
		merchant.expectedChannel = 1
		quote, err := svc.CatfkProductQuote(ctx, account.ID, "card50")
		require.NoError(t, err)
		assert.Equal(t, "AlipayPc", quote.PaymentMethod)
	})
	t.Run("stale pending order requires unpaid acknowledgement when merchant query fails", func(t *testing.T) {
		svc, account, merchant, upstream := catfkServiceFixture(t)
		order := &storage.CatfkOrder{ID: uuid.NewString(), ChannelID: account.ID, ActiveChannel: &account.ID, GoodsKey: "card50", AmountCents: 5000, TradeNo: "CATEXPIRED", State: "pending", CreatedAt: time.Now().Add(-24 * time.Hour)}
		require.NoError(t, svc.Channels.ReserveCatfkOrder(ctx, account, order))
		merchant.queryFailure = true
		_, err := svc.PollCatfkOrder(ctx, account.ID, order.ID)
		require.Error(t, err)
		_, err = svc.ResolveCatfkOrder(ctx, account.ID, order.ID, false)
		require.Error(t, err)
		_, err = svc.ResolveCatfkOrder(ctx, account.ID+1, order.ID, true)
		require.Error(t, err)
		resolved, err := svc.ResolveCatfkOrder(ctx, account.ID, order.ID, true)
		require.NoError(t, err)
		assert.Equal(t, "resolved", resolved.State)
		assert.Nil(t, resolved.ActiveChannel)
		assert.Equal(t, "CATEXPIRED", resolved.TradeNo, "retain the journal for manual follow-up")
		next := &storage.CatfkOrder{ID: uuid.NewString(), ChannelID: account.ID, ActiveChannel: &account.ID, GoodsKey: "card50", AmountCents: 5000, State: "creating"}
		require.NoError(t, svc.Channels.ReserveCatfkOrder(ctx, account, next))
		assert.Zero(t, merchant.orders.Load())
		assert.Zero(t, upstream.redeems.Load())
	})
	t.Run("unpaid acknowledgement cannot close fresh or known paid orders", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			state string
			age   time.Duration
			paid  bool
			code  string
		}{
			{"fresh", "pending", time.Minute, false, ""},
			{"merchant paid", "pending", 24 * time.Hour, true, ""},
			{"locally paid", "paid", 24 * time.Hour, false, ""},
			{"delivered", "pending", 24 * time.Hour, false, "synthetic-cipher"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				svc, account, merchant, upstream := catfkServiceFixture(t)
				order := &storage.CatfkOrder{ID: uuid.NewString(), ChannelID: account.ID, ActiveChannel: &account.ID, State: tc.state, CodeCipher: tc.code, CreatedAt: time.Now().Add(-tc.age)}
				require.NoError(t, svc.Channels.ReserveCatfkOrder(ctx, account, order))
				merchant.paid.Store(tc.paid)
				_, err := svc.ResolveCatfkOrder(ctx, account.ID, order.ID, true)
				require.Error(t, err)
				saved, err := svc.LatestCatfkOrder(ctx, account.ID)
				require.NoError(t, err)
				assert.Equal(t, tc.state, saved.State)
				assert.NotNil(t, saved.ActiveChannel)
				assert.Zero(t, merchant.orders.Load())
				assert.Zero(t, upstream.redeems.Load())
			})
		}
	})
	t.Run("shop homepage lists and quotes cards across categories", func(t *testing.T) {
		svc, account, merchant, _ := catfkServiceFixture(t)
		merchant.wholeShop = true
		link := "https://catfk.com/shop/STORE?user_id=196"
		_, err := svc.Update(account.ID, UpdateInput{CatfkURL: &link})
		require.NoError(t, err)
		products, err := svc.CatfkProducts(ctx, account.ID)
		require.NoError(t, err)
		require.Len(t, products, 2)
		assert.Equal(t, "card10", products[0].Key)
		assert.Equal(t, "card50", products[1].Key)
		quote, err := svc.CatfkProductQuote(ctx, account.ID, "card50")
		require.NoError(t, err)
		assert.EqualValues(t, 5000, quote.AmountCents)
		order, err := svc.CreateCatfkOrder(ctx, account.ID, CatfkPurchaseInput{ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 5000})
		require.NoError(t, err)
		assert.Equal(t, "pending", order.State)
		assert.EqualValues(t, 1, merchant.orders.Load())
	})
	t.Run("category links retain their product restriction", func(t *testing.T) {
		svc, account, merchant, _ := catfkServiceFixture(t)
		merchant.wholeShop = true
		link := "https://catfk.com/shop/STORE/FIRST"
		_, err := svc.Update(account.ID, UpdateInput{CatfkURL: &link})
		require.NoError(t, err)
		products, err := svc.CatfkProducts(ctx, account.ID)
		require.NoError(t, err)
		require.Len(t, products, 1)
		assert.Equal(t, "card10", products[0].Key)
		_, err = svc.CatfkProductQuote(ctx, account.ID, "card50")
		require.Error(t, err)
		_, err = svc.CreateCatfkOrder(ctx, account.ID, CatfkPurchaseInput{ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 5000})
		require.Error(t, err)
		assert.Zero(t, merchant.orders.Load())
		_, err = svc.catfkClient.Products(ctx, catfk.Store{Token: "STORE", Category: "MISSING"})
		require.Error(t, err, "an unknown category must not fall back to the entire shop")
	})
	t.Run("merchant may enforce a smaller page size", func(t *testing.T) {
		svc, account, merchant, _ := catfkServiceFixture(t)
		merchant.paginated = true
		products, err := svc.CatfkProducts(ctx, account.ID)
		require.NoError(t, err)
		require.Len(t, products, 2)
		assert.Equal(t, "card2", products[1].Key)
	})
	t.Run("HTTP checkout, refresh, restart and exactly one redemption", func(t *testing.T) {
		svc, account, merchant, upstream := catfkServiceFixture(t)
		input := CatfkPurchaseInput{ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 5000}
		order, err := svc.CreateCatfkOrder(ctx, account.ID, input)
		require.NoError(t, err)
		assert.Equal(t, "pending", order.State)
		_, err = svc.CreateCatfkOrder(ctx, account.ID, input)
		require.NoError(t, err)
		assert.EqualValues(t, 1, merchant.orders.Load())
		for range 2 {
			qr, err := svc.CatfkOrderQR(ctx, account.ID, order.ID)
			require.NoError(t, err)
			assert.Equal(t, "https://qr.alipay.com/synthetic-code", qr.QRCode)
			assert.WithinDuration(t, time.Now().Add(90*time.Second), qr.ExpiresAt, time.Second)
		}
		assert.EqualValues(t, 1, merchant.orders.Load(), "QR refresh never makes a new purchase")
		pending, err := svc.PollCatfkOrder(ctx, account.ID, order.ID)
		require.NoError(t, err)
		assert.Equal(t, "pending", pending.State)
		assert.Zero(t, upstream.redeems.Load())
		merchant.paid.Store(true)
		// An independent service instance shares only the database journal.
		restarted := NewService(svc.Channels, svc.AuthSessions, svc.Captchas, svc.Rates, svc.MonitorLogs, svc.Cipher)
		restarted.catfkClient = svc.catfkClient
		var wg sync.WaitGroup
		for _, instance := range []*Service{svc, restarted} {
			wg.Go(func() { _, err := instance.PollCatfkOrder(ctx, account.ID, order.ID); assert.NoError(t, err) })
		}
		wg.Wait()
		final, err := restarted.LatestCatfkOrder(ctx, account.ID)
		require.NoError(t, err)
		assert.Equal(t, "completed", final.State)
		assert.Empty(t, final.CodeCipher)
		assert.Nil(t, final.ActiveChannel)
		assert.EqualValues(t, 1, upstream.redeems.Load())
		updated, err := svc.Channels.FindByID(account.ID)
		require.NoError(t, err)
		require.NotNil(t, updated.LastBalance)
		assert.Equal(t, 63.0, *updated.LastBalance)
		_, err = restarted.PollCatfkOrder(ctx, account.ID, order.ID)
		require.NoError(t, err)
		assert.EqualValues(t, 1, upstream.redeems.Load())
	})
	t.Run("untrusted product, quote and purchase ID cannot create orders", func(t *testing.T) {
		svc, account, merchant, _ := catfkServiceFixture(t)
		for _, input := range []CatfkPurchaseInput{{ID: "bad", GoodsKey: "card50", AmountCents: 5000}, {ID: uuid.NewString(), GoodsKey: "foreign", AmountCents: 5000}, {ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 1000}} {
			_, err := svc.CreateCatfkOrder(ctx, account.ID, input)
			require.Error(t, err)
		}
		assert.Zero(t, merchant.orders.Load())
	})
	t.Run("lost create outcome never repeats purchase", func(t *testing.T) {
		svc, account, merchant, _ := catfkServiceFixture(t)
		merchant.createFailure = true
		input := CatfkPurchaseInput{ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 5000}
		order, err := svc.CreateCatfkOrder(ctx, account.ID, input)
		require.NoError(t, err)
		assert.Equal(t, "uncertain", order.State)
		_, err = svc.CreateCatfkOrder(ctx, account.ID, input)
		require.NoError(t, err)
		input.ID = uuid.NewString()
		_, err = svc.CreateCatfkOrder(ctx, account.ID, input)
		require.Error(t, err)
		assert.EqualValues(t, 1, merchant.orders.Load())
	})
	t.Run("cancelled caller still journals accepted purchase", func(t *testing.T) {
		svc, account, merchant, _ := catfkServiceFixture(t)
		cancelled, cancel := context.WithCancel(ctx)
		defer cancel()
		merchant.cancelAfterCreate = cancel
		order, err := svc.CreateCatfkOrder(cancelled, account.ID, CatfkPurchaseInput{ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 5000})
		require.NoError(t, err)
		assert.Equal(t, "pending", order.State)
		assert.Equal(t, "CATTEST50", order.TradeNo)
	})
	t.Run("delivery mismatch cannot redeem", func(t *testing.T) {
		svc, account, merchant, upstream := catfkServiceFixture(t)
		order, err := svc.CreateCatfkOrder(ctx, account.ID, CatfkPurchaseInput{ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 5000})
		require.NoError(t, err)
		merchant.paid.Store(true)
		merchant.wrongAmount = true
		_, err = svc.PollCatfkOrder(ctx, account.ID, order.ID)
		require.Error(t, err)
		assert.Zero(t, upstream.redeems.Load())
	})
	t.Run("ambiguous redemption is encrypted, scoped and not retried", func(t *testing.T) {
		svc, account, merchant, upstream := catfkServiceFixture(t)
		upstream.err = errors.New("synthetic response lost after acceptance")
		order, err := svc.CreateCatfkOrder(ctx, account.ID, CatfkPurchaseInput{ID: uuid.NewString(), GoodsKey: "card50", AmountCents: 5000})
		require.NoError(t, err)
		merchant.paid.Store(true)
		order, err = svc.PollCatfkOrder(ctx, account.ID, order.ID)
		require.NoError(t, err)
		assert.Equal(t, "uncertain", order.State)
		assert.NotContains(t, order.CodeCipher, "synthetic-recharge-code")
		encoded, err := json.Marshal(order)
		require.NoError(t, err)
		assert.NotContains(t, string(encoded), "code_cipher")
		assert.NotContains(t, string(encoded), "synthetic-recharge-code")
		_, err = svc.PollCatfkOrder(ctx, account.ID, order.ID)
		require.NoError(t, err)
		assert.EqualValues(t, 1, upstream.redeems.Load())
		_, err = svc.RevealCatfkCode(ctx, account.ID+1, order.ID)
		require.Error(t, err)
		code, err := svc.RevealCatfkCode(ctx, account.ID, order.ID)
		require.NoError(t, err)
		assert.Equal(t, "synthetic-recharge-code", code)
		account.SiteURL = "https://different-account.example.test"
		require.Error(t, svc.Channels.Update(account))
		require.Error(t, svc.Channels.Delete(account.ID))
		resolved, err := svc.ResolveCatfkOrder(ctx, account.ID, order.ID, false)
		require.NoError(t, err)
		assert.Equal(t, "resolved", resolved.State)
		assert.Nil(t, resolved.ActiveChannel)
		require.NoError(t, svc.Channels.Update(account))
	})
}

func TestCatfkURLAndPaymentValidation(t *testing.T) {
	for _, link := range []string{"http://catfk.com/shop/A/B", "https://catfk.com.evil.test/shop/A/B", "https://catfk.com@127.0.0.1/shop/A/B", "https://catfk.com:443/shop/A/B", "https://catfk.com/item/A", "https://catfk.com/shop/A/B#secret", "https://catfk.com/shop", "https://catfk.com/shop/A/B/C", "https://catfk.com/shop/A/invalid%20category", "https://catfk.com/shop//B"} {
		_, err := catfk.ParseStore(link)
		assert.Error(t, err, link)
	}
	_, err := catfk.ParseStore("https://catfk.com/shop/A/B?user_id=226")
	require.NoError(t, err)
	for _, link := range []string{"https://catfk.com/shop/A", "https://catfk.com/shop/A/", "https://catfk.com/shop/A?user_id=196"} {
		store, err := catfk.ParseStore(link)
		require.NoError(t, err)
		assert.Equal(t, "A", store.Token)
		assert.Empty(t, store.Category)
	}
	client := catfk.New()
	merchant := &catfkHTTPFixture{}
	client.HTTP.Transport = merchant
	_, err = client.QR(context.Background(), "CATTEST50", 1000)
	require.Error(t, err)
	assert.Zero(t, merchant.qrSubmissions.Load(), "amount mismatch must stop before Alipay form submission")
	merchant.externalRedirect = true
	_, err = client.QR(context.Background(), "CATTEST50", 5000)
	require.Error(t, err, "payment redirects cannot reach private or untrusted destinations")
	merchant.externalRedirect = false
	merchant.unsafeQR = true
	_, err = client.QR(context.Background(), "CATTEST50", 5000)
	require.Error(t, err, "untrusted QR content must never be returned to UI")
	for _, amount := range []float64{0, -1, 0.000000001, 1.001, 1000001} {
		_, err := catfk.Cents(amount)
		assert.Error(t, err)
	}
	for _, trade := range []string{"", "../foreign", "CAT&amount=1", strings.Repeat("a", 65)} {
		_, err := catfk.CashierURL(trade)
		assert.Error(t, err, "cashier URLs must only contain a validated existing order identifier")
	}
}

func TestCatfkLiveReadOnlyProducts(t *testing.T) {
	link := os.Getenv("CATFK_TEST_LIVE_STORE")
	if link == "" {
		t.Skip("live read-only store link not configured")
	}
	store, err := catfk.ParseStore(link)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := catfk.New()
	products, err := client.Products(ctx, store)
	require.NoError(t, err)
	require.NotEmpty(t, products)
	t.Logf("live HTTP-only card products: %d", len(products))
	quote, err := client.Quote(ctx, store, products[0].Key)
	require.NoError(t, err)
	assert.Positive(t, quote.AmountCents)
}

// Optional real-engine verification. Test databases must be isolated: only the
// tables owned by this fixture are reset. No production database is accepted
// without an explicit CATFK_TEST_*_DSN environment variable.
func TestCatfkDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var db *gorm.DB
			var err error
			switch dialect {
			case "sqlite":
				path := os.Getenv("CATFK_TEST_SQLITE_UPGRADE_PATH")
				if path == "" {
					path = filepath.Join(t.TempDir(), "catfk.db")
				}
				db, err = storage.Open(storage.DBConfig{Path: path})
			case "mysql":
				dsn := os.Getenv("CATFK_TEST_MYSQL_DSN")
				if dsn == "" {
					t.Skip("isolated MySQL DSN not configured")
				}
				db, err = gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
			case "postgres":
				dsn := os.Getenv("CATFK_TEST_POSTGRES_DSN")
				if dsn == "" {
					t.Skip("isolated PostgreSQL DSN not configured")
				}
				db, err = gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
			}
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			t.Logf("real database dialect: %s", db.Dialector.Name())
			var version string
			versionQuery := "SELECT VERSION()"
			if dialect == "sqlite" {
				versionQuery = "SELECT sqlite_version()"
			}
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("database version: %s", version)
			existingUpgrade := os.Getenv("CATFK_TEST_EXISTING_UPGRADE") == "1"
			scenarios := []string{"fresh", "upgrade", "payment-method-upgrade"}
			if existingUpgrade {
				scenarios = []string{"upgrade"}
			}
			for _, scenario := range scenarios {
				t.Run(scenario, func(t *testing.T) {
					if existingUpgrade {
						require.True(t, db.Migrator().HasTable(&storage.Channel{}))
						require.False(t, db.Migrator().HasColumn(&storage.Channel{}, "catfk_url"))
						require.False(t, db.Migrator().HasTable(&storage.CatfkOrder{}))
					} else {
						require.NoError(t, db.Migrator().DropTable(&storage.CatfkOrder{}, &storage.Channel{}))
					}
					if scenario == "upgrade" && !existingUpgrade {
						// The released Channel schema has exactly these columns
						// except the two additive Catfk configuration columns.
						require.NoError(t, db.AutoMigrate(&storage.Channel{}))
						require.NoError(t, db.Migrator().DropColumn(&storage.Channel{}, "catfk_url"))
						require.NoError(t, db.Migrator().DropColumn(&storage.Channel{}, "catfk_contact"))
						require.NoError(t, db.Table("channels").Create(map[string]any{"name": "preserved-account", "type": "newapi", "site_url": "https://example.test", "username": "account", "password_cipher": "synthetic-encrypted"}).Error)
					}
					if scenario == "payment-method-upgrade" {
						require.NoError(t, db.AutoMigrate(&storage.Channel{}, &storage.CatfkOrder{}))
						require.NoError(t, db.Migrator().DropColumn(&storage.CatfkOrder{}, "payment_method"))
						require.NoError(t, db.Table("channels").Create(map[string]any{"name": "preserved-account", "type": "newapi", "site_url": "https://example.test", "username": "account", "password_cipher": "synthetic-encrypted"}).Error)
						require.NoError(t, db.Table("catfk_orders").Create(map[string]any{"id": "legacy-alipay-order", "channel_id": 1, "goods_key": "legacy", "amount_cents": 5000, "state": "completed"}).Error)
					}
					for range 2 {
						require.NoError(t, storage.AutoMigrate(db))
					}
					if dialect == "postgres" && scenario != "fresh" {
						// A startup upgrade opens a new application pool. Do the
						// same here rather than retaining prepared SELECT * plans
						// from the deliberately dropped/recreated fixture schema.
						require.NoError(t, sqlDB.Close())
						db, err = gorm.Open(postgres.Open(os.Getenv("CATFK_TEST_POSTGRES_DSN")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
						require.NoError(t, err)
						sqlDB, err = db.DB()
						require.NoError(t, err)
					}
					repo := storage.NewChannels(db)
					if scenario != "fresh" {
						preserved, err := repo.FindByID(1)
						require.NoError(t, err)
						assert.Equal(t, "preserved-account", preserved.Name)
						assert.Equal(t, "synthetic-encrypted", preserved.PasswordCipher)
						assert.Empty(t, preserved.CatfkURL)
					}
					if scenario == "payment-method-upgrade" {
						legacy, err := repo.CatfkOrder(context.Background(), 1, "legacy-alipay-order")
						require.NoError(t, err)
						assert.Equal(t, "AlipayPc", legacy.PaymentMethod)
						assert.Equal(t, "completed", legacy.State)
					}
					account := &storage.Channel{Name: "matrix-account", Type: storage.ChannelTypeNewAPI, SiteURL: "https://example.test", Username: "account", CatfkURL: "https://catfk.com/shop/A/B", CatfkContact: "synthetic@example.test"}
					require.NoError(t, repo.Create(account))
					cipher, err := crypto.NewCipher("synthetic-matrix-master")
					require.NoError(t, err)
					encrypted, err := cipher.Encrypt("synthetic-code")
					require.NoError(t, err)
					order := &storage.CatfkOrder{ID: uuid.NewString(), ChannelID: account.ID, ActiveChannel: &account.ID, GoodsKey: "card", AmountCents: 5000, PaymentMethod: "WeixinJspay", State: "pending", CodeCipher: encrypted}
					ctx := context.Background()
					stale := *account
					stale.Type = storage.ChannelTypeSub2API
					require.Error(t, repo.ReserveCatfkOrder(ctx, &stale, order), "changed account type invalidates checkout preflight")
					require.NoError(t, repo.ReserveCatfkOrder(ctx, account, order))
					duplicate := *order
					duplicate.ID = uuid.NewString()
					require.Error(t, repo.ReserveCatfkOrder(ctx, account, &duplicate))
					require.Error(t, repo.Delete(account.ID))
					var winners atomic.Int32
					var claims sync.WaitGroup
					for range 2 {
						claims.Go(func() {
							claimed, err := repo.TransitionCatfkOrder(ctx, account.ID, order.ID, "pending", "redeeming", nil)
							assert.NoError(t, err)
							if claimed {
								winners.Add(1)
							}
						})
					}
					claims.Wait()
					assert.EqualValues(t, 1, winners.Load(), "only one process may claim redemption")
					claimed, err := repo.TransitionCatfkOrder(ctx, account.ID, order.ID, "pending", "redeeming", nil)
					require.NoError(t, err)
					assert.False(t, claimed)
					_, err = repo.TransitionCatfkOrder(ctx, account.ID, order.ID, "redeeming", "completed", nil)
					require.NoError(t, err)
					saved, err := repo.CatfkOrder(ctx, account.ID, order.ID)
					require.NoError(t, err)
					assert.Equal(t, "WeixinJspay", saved.PaymentMethod)
					assert.Empty(t, saved.CodeCipher)
					assert.Nil(t, saved.ActiveChannel)
					require.NoError(t, repo.ReserveCatfkOrder(ctx, account, &duplicate))
					// Exercise the stale-order recovery with each actual engine.
					_, err = repo.TransitionCatfkOrder(ctx, account.ID, duplicate.ID, "pending", "resolved", map[string]any{"active_channel": nil, "code_cipher": ""})
					require.NoError(t, err)
					staleOrder := &storage.CatfkOrder{ID: uuid.NewString(), ChannelID: account.ID, ActiveChannel: &account.ID, State: "pending", TradeNo: "CATEXPIRED", CreatedAt: time.Now().Add(-24 * time.Hour)}
					require.NoError(t, repo.ReserveCatfkOrder(ctx, account, staleOrder))
					merchant := &catfkHTTPFixture{queryFailure: true}
					svc := &Service{Channels: repo, catfkClient: &catfk.Client{HTTP: &http.Client{Transport: merchant}}}
					_, err = svc.ResolveCatfkOrder(ctx, account.ID, staleOrder.ID, false)
					require.Error(t, err)
					resolved, err := svc.ResolveCatfkOrder(ctx, account.ID, staleOrder.ID, true)
					require.NoError(t, err)
					assert.Equal(t, "resolved", resolved.State)
					assert.Nil(t, resolved.ActiveChannel)
					next := &storage.CatfkOrder{ID: uuid.NewString(), ChannelID: account.ID, ActiveChannel: &account.ID, State: "creating"}
					require.NoError(t, repo.ReserveCatfkOrder(ctx, account, next))
					assert.Zero(t, merchant.orders.Load())
				})
			}
		})
	}
}
