package controller

import (
	"context"
	"testing"
)

func TestLibDocsPointerPinsIPLiteralEndpoint(t *testing.T) {
	c := &SecureControl{Config: SecureConfig{LibDocsURL: "https://203.0.113.7/api/v2"}}
	pin := c.libdocsPointer(context.Background())
	if pin == nil || len(pin.IPs) != 1 || pin.IPs[0] != "203.0.113.7" || pin.Port != 443 {
		t.Fatalf("pin = %+v, want 203.0.113.7:443", pin)
	}
	c.Config.LibDocsURL = "http://198.51.100.9:8443/api/v2"
	pin = c.libdocsPointer(context.Background())
	if pin == nil || len(pin.IPs) != 1 || pin.IPs[0] != "198.51.100.9" || pin.Port != 8443 {
		t.Fatalf("pin = %+v, want 198.51.100.9:8443", pin)
	}
}

func TestLibDocsPointerEmptyAndInvalid(t *testing.T) {
	c := &SecureControl{Config: SecureConfig{}}
	if pin := c.libdocsPointer(context.Background()); pin != nil {
		t.Fatalf("pin = %+v, want nil for empty URL", pin)
	}
	c.Config.LibDocsURL = "ftp://203.0.113.7/api"
	if pin := c.libdocsPointer(context.Background()); pin != nil {
		t.Fatalf("pin = %+v, want nil for non-http URL", pin)
	}
	for _, bad := range []string{"https://203.0.113.7/api?x=1", "https://203.0.113.7/api#frag", "https://203.0.113.7/api?"} {
		c.Config.LibDocsURL = bad
		if pin := c.libdocsPointer(context.Background()); pin != nil {
			t.Fatalf("pin = %+v, want nil for %s", pin, bad)
		}
	}
}
