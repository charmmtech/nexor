package nexor

import (
	"context"
	"os"
	"strings"
	"time"

	"github.com/charmmtech/nextools"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Event envelope headers. Every message published through nexor carries them, so a consumer (the
// activity log above all) can tell what happened, to what, by whom, for which tenant and when without
// knowing each event's protobuf type. The body is still the protobuf event, unchanged. The campaign
// service's outbox writes the same headers.
const (
	HeaderEventID       = "Charmm-Event-Id"
	HeaderEventType     = "Charmm-Event-Type" // the protobuf message's full name
	HeaderOccurredAt    = "Charmm-Occurred-At"
	HeaderSource        = "Charmm-Source" // the publishing service
	HeaderSubjectID     = "Charmm-Subject-Id"
	HeaderActorID       = "Charmm-Actor-Id"
	HeaderActorName     = "Charmm-Actor-Name"
	HeaderActorEmail    = "Charmm-Actor-Email"
	HeaderActorRole     = "Charmm-Actor-Role"
	HeaderActorKind     = "Charmm-Actor-Kind" // "user" or "service"
	HeaderTenantCountry = "Charmm-Tenant-Country"
	HeaderTenantState   = "Charmm-Tenant-State"
)

// Envelope builds the headers for an event published in ctx: the actor from the request's user
// claims and the tenant from its tenant headers, when present. subjectID is the id of the thing the
// event is about (a supplier, a wallet); pass "" to leave it out.
func Envelope(ctx context.Context, eventID, eventType, source, subjectID string, occurredAt time.Time) nats.Header {
	h := nats.Header{}
	set := func(key, value string) {
		if value = strings.TrimSpace(strings.NewReplacer("\r", " ", "\n", " ").Replace(value)); value != "" {
			h.Set(key, value)
		}
	}
	set(HeaderEventID, eventID)
	set(HeaderEventType, eventType)
	set(HeaderOccurredAt, occurredAt.UTC().Format(time.RFC3339Nano))
	set(HeaderSource, source)
	set(HeaderSubjectID, subjectID)

	if claims, ok := ctx.Value(nextools.ContextKeyUser).(*nextools.Claims); ok && claims != nil {
		set(HeaderActorID, claims.Id)
		name := claims.Name
		if name == "" {
			name = claims.PreferredUsername
		}
		if claims.IsClientToken() {
			set(HeaderActorKind, "service")
			if name == "" || strings.HasPrefix(name, "service-account-") {
				name = claims.Azp
			}
		} else {
			set(HeaderActorKind, "user")
		}
		set(HeaderActorName, name)
		set(HeaderActorEmail, claims.Email)
		set(HeaderActorRole, claims.GetRole())
	}
	if country, ok := ctx.Value(nextools.XCountryKey).(string); ok {
		set(HeaderTenantCountry, country)
	}
	if state, ok := ctx.Value(nextools.XStateKey).(string); ok {
		set(HeaderTenantState, state)
	}
	return h
}

// SubjectIDOf finds the id of what an event is about, for events published without one. For an
// event on "supplier.approved" it looks, in order, for a string field supplier_id, a message field
// supplier with an id, then a string field id. It returns "" when there is none.
func SubjectIDOf(subject string, msg proto.Message) string {
	if msg == nil {
		return ""
	}
	entity, _, _ := strings.Cut(subject, ".")
	fields := msg.ProtoReflect().Descriptor().Fields()
	value := msg.ProtoReflect()

	stringField := func(name string) string {
		if fd := fields.ByName(protoreflect.Name(name)); fd != nil && fd.Kind() == protoreflect.StringKind && fd.Cardinality() != protoreflect.Repeated {
			return value.Get(fd).String()
		}
		return ""
	}
	if id := stringField(entity + "_id"); id != "" {
		return id
	}
	if fd := fields.ByName(protoreflect.Name(entity)); fd != nil && fd.Kind() == protoreflect.MessageKind && fd.Cardinality() != protoreflect.Repeated && value.Has(fd) {
		inner := value.Get(fd).Message()
		if idField := inner.Descriptor().Fields().ByName("id"); idField != nil && idField.Kind() == protoreflect.StringKind {
			if id := inner.Get(idField).String(); id != "" {
				return id
			}
		}
	}
	return stringField("id")
}

// source names the publishing service: APP.NAME, else NEXOR.CLIENT.
func (n *nexor) source() string {
	if name := os.Getenv("APP.NAME"); name != "" {
		return name
	}
	return n.cfg.ClientName
}

func newEventID() string { return uuid.NewString() }
