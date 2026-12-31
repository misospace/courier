package bootstrap

import (
	"strings"
	"testing"
)

func TestParseCapacityParkingDefaultsAndBounds(t *testing.T) {
	profiles, err := Parse([]byte(`{"profiles":[{"name":"local","roles":{"coordinator":"m"},"capacityParking":{}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	policy := profiles[0].CapacityParking
	if policy == nil || policy.MaxParkSeconds != defaultCapacityParkSeconds ||
		policy.MaxWakeAttempts != defaultCapacityWakeAttempts || policy.ProbeIntervalSeconds != defaultCapacityProbeSeconds {
		t.Fatalf("capacityParking defaults = %#v", policy)
	}
	for name, document := range map[string]string{
		"park too short":  `{"profiles":[{"name":"local","roles":{"coordinator":"m"},"capacityParking":{"maxParkSeconds":59}}]}`,
		"wake too large":  `{"profiles":[{"name":"local","roles":{"coordinator":"m"},"capacityParking":{"maxWakeAttempts":11}}]}`,
		"probe too short": `{"profiles":[{"name":"local","roles":{"coordinator":"m"},"capacityParking":{"probeIntervalSeconds":4}}]}`,
	} {
		if _, err := Parse([]byte(document)); err == nil || !strings.Contains(err.Error(), "capacityParking") {
			t.Fatalf("%s: Parse error = %v, want capacityParking bound refusal", name, err)
		}
	}
}
