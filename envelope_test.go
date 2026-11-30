package nexor

import (
	"context"
	"testing"
	"time"

	v1 "github.com/charmmtech/nexor/gen/charmmtech/nexor/v1"
	"github.com/charmmtech/nextools"
	natsserver "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestSubjectIDOf(t *testing.T) {
	product := &v1.ProductCreated{Id: "p-1", SupplierId: "s-1"}
	for _, c := range []struct {
		subject string
		msg     any
		want    string
	}{
		{"supplier.created", product, "s-1"},                    // <entity>_id
		{"product.created", &v1.Event{Product: product}, "p-1"}, // <entity> message with an id
		{"product.created", product, "p-1"},                     // plain id
		{"wallet.created", &v1.Event{Name: "x"}, ""},            // nothing to find
		{"product.created", &v1.Event{Name: "no product"}, ""},  // unset message field
	} {
		var got string
		switch m := c.msg.(type) {
		case *v1.ProductCreated:
			got = SubjectIDOf(c.subject, m)
		case *v1.Event:
			got = SubjectIDOf(c.subject, m)
		}
		if got != c.want {
			t.Errorf("SubjectIDOf(%q, %v) = %q, want %q", c.subject, c.msg, got, c.want)
		}
	}
}

func TestEnvelope(t *testing.T) {
	at := time.Date(2026, 11, 30, 20, 0, 0, 0, time.UTC)
	claims := &nextools.Claims{Id: "user-1", Name: "Ama Mensah", Email: "ama@example.com", Typ: "Bearer"}
	claims.RealmAccess.Roles = []string{"Campaign Manager"}
	ctx := context.WithValue(context.Background(), nextools.ContextKeyUser, claims)
	ctx = context.WithValue(ctx, nextools.XCountryKey, "GH")
	ctx = context.WithValue(ctx, nextools.XStateKey, "GH-AA")

	h := Envelope(ctx, "e-1", "charmmtech.supplier.v1.SupplierApprovedEvent", "supplier", "s-1", at)
	for key, want := range map[string]string{
		HeaderEventID: "e-1", HeaderEventType: "charmmtech.supplier.v1.SupplierApprovedEvent",
		HeaderOccurredAt: "2026-11-30T20:00:00Z", HeaderSource: "supplier", HeaderSubjectID: "s-1",
		HeaderActorID: "user-1", HeaderActorName: "Ama Mensah", HeaderActorEmail: "ama@example.com",
		HeaderActorKind: "user", HeaderTenantCountry: "GH", HeaderTenantState: "GH-AA",
	} {
		if got := h.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}

	// No request context (a background job): no actor or tenant, and no empty headers.
	h = Envelope(context.Background(), "e-2", "T", "supplier", "", at)
	for _, key := range []string{HeaderActorID, HeaderActorKind, HeaderTenantCountry, HeaderSubjectID} {
		if _, present := h[key]; present {
			t.Errorf("%s should be absent, got %q", key, h.Get(key))
		}
	}
}

func TestPublishSendsTheEnvelope(t *testing.T) {
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	server := natsserver.RunServer(&opts)
	defer server.Shutdown()

	t.Setenv("APP.NAME", "product")
	client := New(server.ClientURL(), nextools.NewLoggerBuilder().Build()).(*nexor)
	client.Connect()
	defer client.Close()

	ctx := context.WithValue(context.Background(), nextools.XCountryKey, "GH")
	if err := client.CreateStream(ctx, jetstream.StreamConfig{Name: "PRODUCT", Subjects: []string{"product.>"}}); err != nil {
		t.Fatal(err)
	}
	if err := client.Publish(ctx, "product.created", &v1.ProductCreated{Id: "p-9", Name: "Phone"}); err != nil {
		t.Fatal(err)
	}

	stream, _ := client.JetStream().Stream(ctx, "PRODUCT")
	stored, err := stream.GetMsg(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	h := nats.Header(stored.Header)
	if h.Get(HeaderSubjectID) != "p-9" || h.Get(HeaderSource) != "product" || h.Get(HeaderTenantCountry) != "GH" ||
		h.Get(HeaderEventType) != "charmmtech.nexor.v1.ProductCreated" || h.Get(HeaderEventID) == "" ||
		h.Get(nats.MsgIdHdr) != h.Get(HeaderEventID) {
		t.Fatalf("headers = %v", h)
	}
}
