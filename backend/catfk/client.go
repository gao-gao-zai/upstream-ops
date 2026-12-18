// Package catfk implements the public card-store checkout protocol over HTTP.
package catfk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/google/uuid"
	"golang.org/x/net/html"
)

const origin = "https://catfk.com"
const maxBody = 2 << 20

var publicKey = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

type Store struct {
	Token    string
	Category string
}

// ParseStore accepts the store/category links used by the public card shop.
// Query parameters such as user_id are marketing metadata, never credentials.
func ParseStore(raw string) (Store, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme != "https" || u.Host != "catfk.com" || u.User != nil || u.Fragment != "" || len(raw) > 512 {
		return Store{}, errors.New("Catfk requires an HTTPS catfk.com shop link")
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if (len(parts) != 2 && len(parts) != 3) || parts[0] != "shop" || !publicKey.MatchString(parts[1]) {
		return Store{}, errors.New("Catfk requires a /shop/{store} or /shop/{store}/{category} link")
	}
	store := Store{Token: parts[1]}
	if len(parts) == 3 {
		if !publicKey.MatchString(parts[2]) {
			return Store{}, errors.New("invalid Catfk category identifier")
		}
		store.Category = parts[2]
	}
	return store, nil
}

func Cents(amount float64) (int64, error) {
	if math.IsNaN(amount) || math.IsInf(amount, 0) || amount <= 0 || amount > 1000000 || math.Abs(amount*100-math.Round(amount*100)) > 0.000001 {
		return 0, errors.New("invalid Catfk amount")
	}
	cents := int64(math.Round(amount * 100))
	if cents < 1 {
		return 0, errors.New("invalid Catfk amount")
	}
	return cents, nil
}

type Product struct {
	Key    string  `json:"goods_key"`
	Name   string  `json:"name"`
	Price  float64 `json:"price"`
	Type   string  `json:"goods_type"`
	Extend struct {
		Stock int `json:"stock_count"`
	} `json:"extend"`
}

type Checkout struct {
	TradeNo string  `json:"trade_no"`
	Amount  float64 `json:"total_amount"`
	PayURL  string  `json:"payurl"`
}

type PaymentQuote struct {
	ChannelID     int
	AmountCents   int64
	PaymentMethod string
}

type Delivery struct {
	TradeNo  string  `json:"trade_no"`
	Amount   float64 `json:"total_amount"`
	Quantity int     `json:"quantity"`
	Status   int     `json:"status"`
	Sendout  int     `json:"sendout"`
	Goods    struct {
		Key string `json:"goods_key"`
	} `json:"goods"`
	Response struct {
		Cards []string `json:"cards"`
	} `json:"response"`
}

// Client has no upstream-account credentials and never uses the system proxy.
// A fresh cookie jar is allocated for each payment-page visit.
type Client struct{ HTTP *http.Client }

func New() *Client {
	guard := egress.NewGuard()
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.Proxy = nil
	return &Client{HTTP: &http.Client{
		Timeout:   30 * time.Second,
		Transport: guard.WrapTransport(base, ""),
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > 8 || !paymentURL(req.URL) {
				return errors.New("Catfk payment redirect blocked")
			}
			return nil
		},
	}}
}

func paymentURL(u *url.URL) bool {
	if u == nil || u.Scheme != "https" || u.User != nil || u.Port() != "" {
		return false
	}
	switch u.Host {
	case "catfk.com", "openapi.alipay.com", "unitradeprod.alipay.com", "excashier.alipay.com":
		return true
	}
	return false
}

func (c *Client) request(ctx context.Context, client *http.Client, method, rawURL, contentType string, body io.Reader) ([]byte, error) {
	u, err := url.Parse(rawURL)
	if err != nil || !paymentURL(u) {
		return nil, errors.New("Catfk destination blocked")
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, errors.New("invalid Catfk request")
	}
	req.Header.Set("Accept", "application/json,text/html")
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/130.0.0.0 Safari/537.36")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, errors.New("Catfk HTTP request failed; verify the existing order before retrying")
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxBody+1))
	if err != nil || len(data) > maxBody {
		return nil, errors.New("invalid Catfk response size")
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Catfk HTTP status %d", res.StatusCode)
	}
	return data, nil
}

func (c *Client) post(ctx context.Context, path string, in, out any) (bool, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return false, err
	}
	data, err := c.request(ctx, c.HTTP, http.MethodPost, origin+path, "application/json", bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	var envelope struct {
		Code    int             `json:"code"`
		Data    json.RawMessage `json:"data"`
		Message string          `json:"msg"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return false, errors.New("invalid Catfk JSON response")
	}
	if envelope.Code != 1 {
		if path == "/shopApi/Pay/query" && envelope.Code == 0 && envelope.Message == "not pay" {
			return false, nil
		}
		return false, errors.New("Catfk rejected the request")
	}
	if out != nil && json.Unmarshal(envelope.Data, out) != nil {
		return false, errors.New("invalid Catfk result")
	}
	return true, nil
}

func (c *Client) Products(ctx context.Context, store Store) ([]Product, error) {
	// The merchant uses category_id=0 for the entire shop. A category link
	// keeps its narrower selection instead of falling back to the whole shop.
	categoryID := 0
	if store.Category != "" {
		var categories []struct {
			ID  int    `json:"id"`
			Key string `json:"category_key"`
		}
		_, err := c.post(ctx, "/shopApi/Shop/categoryList", map[string]any{"token": store.Token, "category_key": store.Category, "goods_type": "card"}, &categories)
		if err != nil {
			return nil, err
		}
		if len(categories) == 1 {
			categoryID = categories[0].ID
		}
		for _, category := range categories {
			if category.Key == store.Category {
				categoryID = category.ID
				break
			}
		}
		if categoryID == 0 {
			return nil, errors.New("Catfk category not found")
		}
	}
	products := []Product{}
	seen := 0
	for page := 1; page <= 10; page++ {
		var result struct {
			Total int       `json:"total"`
			List  []Product `json:"list"`
		}
		_, err := c.post(ctx, "/shopApi/Shop/goodsList", map[string]any{"token": store.Token, "category_id": categoryID, "goods_type": "card", "keywords": "", "current": page, "pageSize": 100}, &result)
		if err != nil {
			return nil, err
		}
		for _, product := range result.List {
			if product.Type == "card" && publicKey.MatchString(product.Key) {
				if _, err := Cents(product.Price); err == nil {
					products = append(products, product)
				}
			}
		}
		seen += len(result.List)
		if len(result.List) == 0 || seen >= result.Total {
			return products, nil
		}
	}
	return nil, errors.New("Catfk category contains too many products")
}

func (c *Client) Quote(ctx context.Context, store Store, key string) (PaymentQuote, error) {
	var methods []struct {
		ID           int    `json:"id"`
		Code         string `json:"code"`
		Status       int    `json:"status"`
		CustomStatus int    `json:"custom_status"`
	}
	_, err := c.post(ctx, "/shopApi/Shop/getUserChannel", map[string]any{"token": store.Token}, &methods)
	if err != nil {
		return PaymentQuote{}, err
	}
	method := 0
	paymentMethod := ""
	// Preserve Alipay for existing shops; use the merchant's WeChat cashier
	// when that is the only supported channel. Never choose an unknown method.
	for _, supported := range []string{"AlipayPc", "WeixinJspay"} {
		for _, item := range methods {
			if item.Code == supported && item.Status == 1 && item.CustomStatus == 1 && item.ID > 0 {
				method, paymentMethod = item.ID, item.Code
				break
			}
		}
		if method != 0 {
			break
		}
	}
	if method == 0 {
		return PaymentQuote{}, errors.New("Catfk supported payment channel unavailable")
	}
	var quote struct {
		Amount float64 `json:"total_amount"`
	}
	_, err = c.post(ctx, "/shopApi/Shop/getGoodsPrice", map[string]any{"goods_key": key, "quantity": 1, "coupon_code": "", "channel_id": method}, &quote)
	if err != nil {
		return PaymentQuote{}, err
	}
	amount, err := Cents(quote.Amount)
	return PaymentQuote{ChannelID: method, AmountCents: amount, PaymentMethod: paymentMethod}, err
}

// CashierURL is the merchant-hosted checkout for an existing order. Encoding
// this URL as a QR lets WeChat open its JSAPI cashier without fetching or
// executing merchant payment HTML on the monitoring server.
func CashierURL(trade string) (string, error) {
	if !publicKey.MatchString(trade) {
		return "", errors.New("invalid Catfk order identifier")
	}
	return origin + "/shopApi/Pay/payment?trade_no=" + url.QueryEscape(trade), nil
}

func (c *Client) Create(ctx context.Context, key, contact string, method int) (Checkout, error) {
	var result Checkout
	_, err := c.post(ctx, "/shopApi/Pay/order", map[string]any{"goods_key": key, "quantity": 1, "coupon_code": "", "channel_id": method, "contact": contact, "query_password": "", "select_cards_ids": []int{}, "extend": map[string]string{"juuid": uuid.NewString()}}, &result)
	if err != nil {
		return result, err
	}
	u, parseErr := url.Parse(result.PayURL)
	if !publicKey.MatchString(result.TradeNo) {
		return Checkout{}, errors.New("invalid Catfk order identifier")
	}
	if parseErr != nil || u.Scheme != "https" || u.Host != "catfk.com" || u.Path != "/shopApi/Pay/payment" || u.User != nil || u.Query().Get("trade_no") != result.TradeNo {
		return result, errors.New("invalid Catfk checkout")
	}
	return result, nil
}

func (c *Client) Paid(ctx context.Context, trade string) (bool, error) {
	return c.post(ctx, "/shopApi/Pay/query", map[string]any{"trade_no": trade}, nil)
}

func (c *Client) Delivery(ctx context.Context, trade string) (Delivery, error) {
	var delivery Delivery
	_, err := c.post(ctx, "/shopApi/Order/info", map[string]any{"trade_no": trade, "dump": 1}, &delivery)
	return delivery, err
}

// QR visits the signed Alipay form exactly as provided by the merchant. Its
// amounts/signatures are never edited, and merchant HTML is never sent to UI.
func (c *Client) QR(ctx context.Context, trade string, expectedCents int64) (string, error) {
	cashier, err := CashierURL(trade)
	if err != nil {
		return "", err
	}
	client := *c.HTTP
	client.Jar, _ = cookiejar.New(nil)
	data, err := c.request(ctx, &client, http.MethodGet, cashier, "", nil)
	if err != nil {
		return "", err
	}
	doc, err := html.Parse(bytes.NewReader(data))
	if err != nil {
		return "", errors.New("invalid Catfk payment page")
	}
	var form *html.Node
	for node := range doc.Descendants() {
		if node.Type == html.ElementNode && node.Data == "form" {
			form = node
			break
		}
	}
	if form == nil {
		return "", errors.New("Catfk payment form not found")
	}
	action := ""
	for _, attr := range form.Attr {
		if attr.Key == "action" {
			action = attr.Val
		}
	}
	u, err := url.Parse(action)
	if err != nil || !paymentURL(u) || u.Host != "openapi.alipay.com" || u.Path != "/gateway.do" {
		return "", errors.New("invalid Alipay form destination")
	}
	fields := url.Values{}
	for node := range form.Descendants() {
		if node.Type != html.ElementNode || node.Data != "input" {
			continue
		}
		name, value := "", ""
		for _, attr := range node.Attr {
			if attr.Key == "name" {
				name = attr.Val
			}
			if attr.Key == "value" {
				value = attr.Val
			}
		}
		if name != "" {
			fields.Add(name, value)
		}
	}
	var business struct {
		Trade  string `json:"out_trade_no"`
		Amount string `json:"total_amount"`
	}
	if json.Unmarshal([]byte(fields.Get("biz_content")), &business) != nil || business.Trade != trade {
		return "", errors.New("Alipay order mismatch")
	}
	var amount float64
	if json.Unmarshal([]byte(business.Amount), &amount) != nil {
		return "", errors.New("invalid Alipay amount")
	}
	cents, err := Cents(amount)
	if err != nil || cents != expectedCents || fields.Get("method") != "alipay.trade.page.pay" {
		return "", errors.New("Alipay amount mismatch")
	}
	data, err = c.request(ctx, &client, http.MethodPost, action, "application/x-www-form-urlencoded", strings.NewReader(fields.Encode()))
	if err != nil {
		return "", err
	}
	doc, err = html.Parse(bytes.NewReader(data))
	if err != nil {
		return "", errors.New("invalid Alipay cashier page")
	}
	for node := range doc.Descendants() {
		if node.Type != html.ElementNode || node.Data != "input" {
			continue
		}
		name, value := "", ""
		for _, attr := range node.Attr {
			if attr.Key == "name" {
				name = attr.Val
			}
			if attr.Key == "value" {
				value = attr.Val
			}
		}
		if name != "qrCode" {
			continue
		}
		qr, err := url.Parse(value)
		if err == nil && qr.Scheme == "https" && qr.Host == "qr.alipay.com" && qr.User == nil && strings.HasPrefix(qr.Path, "/") {
			return value, nil
		}
	}
	return "", errors.New("Alipay QR code unavailable; refresh the existing order")
}
